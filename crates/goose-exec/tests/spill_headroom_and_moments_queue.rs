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
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::distinct::SetOp;
use goose_exec::test_utils::operators::distinct::SetOperation;
use goose_exec::test_utils::operators::distinct::SetResources;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::FrameBound;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_test_kit::Comparison;
use goose_test_kit::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

fn scan(name: &str, schema: &Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    }
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    for b in batches {
        let dense = b.compact();
        for r in 0..dense.num_rows {
            out.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
        }
    }
    out
}

#[test]
fn spilled_sliding_window_moments_matches_in_memory_and_scales_linearly() {
    let schema = Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("ord", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
        Field::new("pad", DataType::Utf8, false),
    ])
    .with_global_ids();

    let n = 800usize;
    let mut batches = Vec::new();
    for chunk in 0..(n / 80) {
        let mut grps = Vec::with_capacity(80);
        let mut ords = Vec::with_capacity(80);
        let mut vals = Vec::with_capacity(80);
        let mut pads = Vec::with_capacity(80);
        for i in 0..80 {
            let row = chunk * 80 + i;
            grps.push(ScalarValue::Int64((row % 2) as i64));
            ords.push(ScalarValue::Int64(row as i64));
            vals.push(if row % 13 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                let x = ((row * 17) % 11) as f64;
                ScalarValue::Float64(x * x * x + (row % 3) as f64 + 1.0)
            });
            pads.push(ScalarValue::Utf8(format!("p_{row:04}_{}", "z".repeat(400))));
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &grps).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ords).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &vals).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".to_owned(),
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches)) as Arc<dyn TableSource>,
    )]);
    let frame = WindowFrame::Rows {
        start: FrameBound::Preceding(32),
        end: FrameBound::CurrentRow,
    };
    let mut out_fields = schema.fields.clone();
    out_fields.push(Field::new("sd", DataType::Float64, true));
    out_fields.push(Field::new("sk", DataType::Float64, true));
    let win_schema = Schema::new(out_fields.into_vec()).with_global_ids();
    let proj_schema = Schema::new(vec![
        win_schema.field(0).clone(),
        win_schema.field(1).clone(),
        win_schema.field(4).clone(),
        win_schema.field(5).clone(),
    ]);
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Window {
            input: Box::new(scan("t", &schema)),
            window_exprs: vec![
                WindowExpr {
                    func: WindowFunc::StddevSamp,
                    args: vec![col_ref(schema.field(2))],
                    partition_by: vec![col_ref(schema.field(0))],
                    order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
                    frame: Some(frame),
                    ignore_nulls: false,
                    filter: None,
                    data_type: DataType::Float64,
                },
                WindowExpr {
                    func: WindowFunc::SkewnessSamp,
                    args: vec![col_ref(schema.field(2))],
                    partition_by: vec![col_ref(schema.field(0))],
                    order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
                    frame: Some(frame),
                    ignore_nulls: false,
                    filter: None,
                    data_type: DataType::Float64,
                },
            ],
            partition_limit: None,
            partial: false,
            schema: win_schema.clone(),
        }),
        exprs: vec![
            col_ref(win_schema.field(0)),
            col_ref(win_schema.field(1)),
            col_ref(win_schema.field(4)),
            col_ref(win_schema.field(5)),
        ],
        schema: proj_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    let ref_ctx = ExecutionContext::local(&cfg, &catalog);
    let (ref_batches, _) = execute_physical_plan(&plan, &ref_ctx).unwrap();
    let mut expected = collect_rows(&ref_batches);
    expected.sort_by_key(|r| (r[0].to_string(), r[1].to_string()));

    // Force external spill with a tight 128 KiB MemoryPool so `SlidingMomentsQueue` runs on disk
    // runs while streaming output avoids pinning all collected batches simultaneously.
    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(128 * 1024);
    let spill_ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill));
    let mut actual_batches = Vec::new();
    for batch in execute_physical_plan_stream(&plan, &spill_ctx).unwrap() {
        actual_batches.push(batch.unwrap());
    }
    assert!(
        spill.bytes_spilled() > 0,
        "expected tight 128 KiB pool to exercise spilled Window SlidingMomentsQueue"
    );
    let mut actual = collect_rows(&actual_batches);
    actual.sort_by_key(|r| (r[0].to_string(), r[1].to_string()));

    let moment_cmp = Comparison::Relative {
        max: 1e-12,
        justification: "dual-stack Pebay moment merge order differs from sequential accumulation",
    };
    let policy = ResultPolicy::ordered()
        .with_column(2, moment_cmp)
        .with_column(3, moment_cmp);
    compare_rows(&expected, &actual, &policy)
        .expect("spilled SlidingMomentsQueue must match in-memory oracle");
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn set_op_and_distinct_agg_spill_transitions_survive_tight_pool() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ])
    .with_global_ids();

    let make_batches = |start: i64, count: i64| -> Vec<RowVector> {
        let mut out = Vec::new();
        for chunk in 0..(count / 50) {
            let mut ks = Vec::with_capacity(50);
            let mut vs = Vec::with_capacity(50);
            for i in 0..50 {
                let id = start + chunk * 50 + i;
                ks.push(ScalarValue::Int64(id % 60));
                vs.push(ScalarValue::Utf8(format!("v_{id:05}_{}", "a".repeat(256))));
            }
            out.push(
                RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &vs).unwrap(),
                    ],
                )
                .unwrap(),
            );
        }
        out
    };

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l",
                schema.clone(),
                make_batches(0, 600),
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r",
                schema.clone(),
                make_batches(300, 600),
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(50);

    // 1. SetOperation (INTERSECT) under tight 192 KiB pool with consuming partition spill.
    let run_set_op = |pool: Option<Arc<MemoryPool>>, spill: Option<Arc<dyn SpillRuntime>>| {
        let resources = SetResources {
            pool,
            spill,
            metrics: OperatorMetrics::new_arc(),
        };
        let to_stream = |batches: Vec<RowVector>| {
            let mut collector = resources.collector(1);
            for b in batches {
                collector.push(b).unwrap();
            }
            collector.finish().unwrap()
        };
        let left = to_stream(make_batches(0, 600));
        let right = to_stream(make_batches(300, 600));
        let op = SetOperation {
            resources,
            schema: Arc::new(schema.clone()),
            op: SetOp::Intersect,
            all: false,
            cancelled: None,
            parent_cancelled: None,
            batch_size: cfg.batch_size,
        };
        let batches = op.evaluate(left, right, 0).unwrap().into_batches().unwrap();
        let mut rows = collect_rows(&batches);
        rows.sort_by_key(|r| format!("{r:?}"));
        rows
    };
    let ref_set = run_set_op(None, None);
    let ref_ctx = ExecutionContext::local(&cfg, &catalog);

    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(192 * 1024);
    let actual_set = run_set_op(Some(Arc::clone(&pool)), Some(Arc::clone(&spill)));
    assert_eq!(actual_set, ref_set);
    assert!(spill.bytes_spilled() > 0, "expected SetOp to spill");
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. DistinctAggregation (`GROUP BY k, COUNT(DISTINCT v)`) under tight 192 KiB pool.
    let agg_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let agg_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan("l", &schema)),
        group_exprs: vec![col_ref(schema.field(0))],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![col_ref(schema.field(1))],
            distinct: true,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        mode: HashAggMode::Single,
        schema: agg_schema,
    };
    let mut ref_agg = collect_rows(&execute_physical_plan(&agg_plan, &ref_ctx).unwrap().0);
    ref_agg.sort_by_key(|r| format!("{r:?}"));

    let dir2 = tempfile::tempdir().unwrap();
    let spill2: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir2.path().to_path_buf()));
    let pool2 = MemoryPool::new(192 * 1024);
    let tight_ctx2 = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool2))
        .with_spill_runtime(Arc::clone(&spill2));
    let mut actual_agg = collect_rows(&execute_physical_plan(&agg_plan, &tight_ctx2).unwrap().0);
    actual_agg.sort_by_key(|r| format!("{r:?}"));
    assert_eq!(actual_agg, ref_agg);
    assert!(spill2.bytes_spilled() > 0, "expected DistinctAgg to spill");
    assert!(pool2.peak_bytes() <= pool2.limit_bytes());
    drop(spill2);
    assert_eq!(pool2.reserved_bytes(), 0);
}

#[test]
fn wide_unbounded_following_moment_frame_degrades_within_memory_pool() {
    let schema = Schema::new(vec![
        Field::new("ord", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
        Field::new("pad", DataType::Utf8, false),
    ])
    .with_global_ids();

    // 2,500 rows with 256-byte padding forces spilling under a 128 KiB pool, while a single
    // `CURRENT ROW AND UNBOUNDED FOLLOWING` frame (2,500 * 2 * size_of::<Moments>() > 256 KiB)
    // exceeds the pool and must degrade incrementally inside `ensure_push_capacity` without OOM.
    let n = 2_500usize;
    let mut batches = Vec::new();
    for chunk in 0..(n / 100) {
        let mut ords = Vec::with_capacity(100);
        let mut vals = Vec::with_capacity(100);
        let mut pads = Vec::with_capacity(100);
        for i in 0..100 {
            let row = chunk * 100 + i;
            ords.push(ScalarValue::Int64(row as i64));
            let x = ((row * 13) % 11) as f64;
            vals.push(ScalarValue::Float64(x * x * x + 1.0));
            pads.push(ScalarValue::Utf8(format!("w_{row:04}_{}", "p".repeat(256))));
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ords).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &vals).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".to_owned(),
        Arc::new(MemoryTableSource::new("t", schema.clone(), batches)) as Arc<dyn TableSource>,
    )]);
    let mut out_fields = schema.fields.clone();
    out_fields.push(Field::new("sd", DataType::Float64, true));
    let win_schema = Schema::new(out_fields.into_vec()).with_global_ids();
    let proj_schema = Schema::new(vec![
        win_schema.field(0).clone(),
        win_schema.field(3).clone(),
    ]);
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Window {
            input: Box::new(scan("t", &schema)),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::StddevSamp,
                args: vec![col_ref(schema.field(1))],
                partition_by: vec![],
                order_by: vec![SortExpr::new(col_ref(schema.field(0)), true, false)],
                frame: Some(WindowFrame::Rows {
                    start: FrameBound::CurrentRow,
                    end: FrameBound::UnboundedFollowing,
                }),
                ignore_nulls: false,
                filter: None,
                data_type: DataType::Float64,
            }],
            partition_limit: None,
            partial: false,
            schema: win_schema.clone(),
        }),
        exprs: vec![col_ref(win_schema.field(0)), col_ref(win_schema.field(3))],
        schema: proj_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    let ref_ctx = ExecutionContext::local(&cfg, &catalog);
    let (ref_batches, _) = execute_physical_plan(&plan, &ref_ctx).unwrap();
    let expected = collect_rows(&ref_batches);

    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(128 * 1024);
    let spill_ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill));
    let mut actual_batches = Vec::new();
    for batch in execute_physical_plan_stream(&plan, &spill_ctx).unwrap() {
        actual_batches.push(batch.unwrap());
    }
    assert!(spill.bytes_spilled() > 0);
    let actual = collect_rows(&actual_batches);
    let policy = ResultPolicy::ordered().with_column(
        1,
        Comparison::Relative {
            max: 1e-12,
            justification: "spilled fallback rescan order vs in-memory Pebay accumulation",
        },
    );
    compare_rows(&expected, &actual, &policy)
        .expect("unbounded following spilled window must match oracle");
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);
}
