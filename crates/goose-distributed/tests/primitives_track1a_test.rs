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

//! Targeted correctness and allocation-reuse regressions for Track 1A:
//! - `HostBatchView` per-thread scratch reuse (`spans`, `_backings`, `sel`) and strict backing
//!   release on `Drop` (including nested views and early `None` exits).
//! - `LaneFilterEval` `out_indices` reuse + `LaneProjectEval` multi-batch parity with canonical
//!   expression evaluation under dense/sparse selections, NULLs, and error fallback.
//! - Filter, projection and aggregate fusion over unqualified memory scans.
//! - Fused aggregate replay when the memory pool denies hash table growth.

use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::cluster::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::test_utils::fault::FailAfterNBytes;
use goose_exec::test_utils::flow::FlowSink;
use goose_exec::test_utils::primitives::span::HostBatchView;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::timeline::Activity;
use goose_ir::timeline::Event;
use goose_ir::timeline::Observer;
use goose_test_kit::fixtures::batches_to_rows;
use goose_test_kit::fixtures::row_batch;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::TableSource;
use goose_vector::Vector;

fn make_test_batch(base: i64, rows: usize, with_selection: bool) -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Float64, true),
        Field::new("c", DataType::Int32, false),
    ]));
    let a_vals: Vec<i64> = (0..rows).map(|i| base + i as i64).collect();
    let b_vals: Vec<f64> = (0..rows)
        .map(|i| ((base + i as i64) % 100) as f64 * 0.5)
        .collect();
    let c_vals: Vec<i32> = (0..rows).map(|i| ((base + i as i64) % 17) as i32).collect();

    // Non-zero bit_offset validity bitmap forces `ColumnBacking::ValidityWords(AlignedBuffer<u64>)`
    // inside `HostBatchView` so Drop release is directly exercised.
    let mut null_bools = Vec::with_capacity(rows + 5);
    null_bools.extend([true; 5]);
    for i in 0..rows {
        null_bools.push(i % 13 != 0);
    }
    let sliced_nulls = Bitmap::from_bools(&null_bools).slice(5, rows);

    let cols = vec![
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&a_vals),
            nulls: Some(sliced_nulls.clone()),
        }),
        Vector::Flat(FlatVector::Float64 {
            values: AlignedBuffer::from_slice(&b_vals),
            nulls: Some(sliced_nulls),
        }),
        Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&c_vals),
            nulls: None,
        }),
    ];
    let mut batch = RowVector::new(schema, cols).unwrap();
    if with_selection {
        let sel_rows: Vec<u32> = (0..rows as u32).filter(|r| r % 5 == 0).collect();
        batch.selection = Some(SelectivityVector::from_sorted_u32_indices(rows, &sel_rows));
    }
    batch
}

#[test]
fn host_batch_view_recycles_scratch_handles_nested_views_and_releases_backings() {
    std::thread::spawn(|| {
        let b1 = make_test_batch(0, 256, true);
        let v1 = HostBatchView::from_row_vector(&b1, None).expect("build view 1");
        let cols_ptr1 = v1.cols_slice().as_ptr() as usize;
        let sel_ptr1 = v1.sel_slice().expect("selection 1").as_ptr() as usize;
        let valid_ptr_a = v1.cols_slice()[0].valid_bits as usize;
        let valid_ptr_b = v1.cols_slice()[1].valid_bits as usize;
        let sel_len1 = v1.sel_slice().unwrap().len();
        assert_eq!(sel_len1, 52);

        // Nested simultaneous view on the same thread must allocate safely without aliasing.
        let b_nested = make_test_batch(500, 128, true);
        let v_nested = HostBatchView::from_row_vector(&b_nested, None).expect("nested view");
        let cols_ptr_nested = v_nested.cols_slice().as_ptr() as usize;
        assert_ne!(cols_ptr_nested, cols_ptr1);
        assert_ne!(
            v_nested.sel_slice().expect("nested sel").as_ptr() as usize,
            sel_ptr1
        );
        // `v_nested` drops first, seeding `spans` (same 3-col cap) in TLS; then `v1` drops,
        // releasing its `ValidityWords` backings and replacing `sel` with its larger 52-elem cap.
        drop(v_nested);
        drop(v1);

        // If `HostBatchView::drop` forgot to clear `_backings`, `valid_ptr_a`/`valid_ptr_b`
        // would stay pinned in TLS and could not be recycled by the `512 B` slab class.
        let probe_slab = AlignedBuffer::from_slice(&[0u64; 4]);
        let probe_ptr = probe_slab.as_ptr() as usize;
        assert!(
            probe_ptr == valid_ptr_a || probe_ptr == valid_ptr_b,
            "dropping HostBatchView must release ValidityWords backings back to the TLS slab pool"
        );
        drop(probe_slab);

        // Dense batch (selection == None) reuses the cached `spans` and preserves `sel` capacity
        // across the dense batch for the subsequent sparse batch.
        let b_dense = make_test_batch(1000, 256, false);
        let v_dense = HostBatchView::from_row_vector(&b_dense, None).expect("dense view");
        assert_eq!(v_dense.cols_slice().as_ptr() as usize, cols_ptr_nested);
        assert!(v_dense.sel_slice().is_none());
        assert_eq!(v_dense.active_len(), 256);
        drop(v_dense);

        // Next sparse batch reuses both `spans` and `sel` allocations with zero heap alloc.
        let b2 = make_test_batch(2000, 256, true);
        let v2 = HostBatchView::from_row_vector(&b2, None).expect("build view 2");
        assert_eq!(v2.cols_slice().as_ptr() as usize, cols_ptr_nested);
        assert_eq!(
            v2.sel_slice().expect("selection 2").as_ptr() as usize,
            sel_ptr1
        );
        assert_eq!(v2.sel_slice().unwrap().len(), sel_len1);
        drop(v2);

        // Early `None` return (out-of-range `needed_cols`) must not poison TLS scratch.
        let bad_needed = [true, true, true, true];
        assert!(HostBatchView::from_row_vector(&b2, Some(&bad_needed)).is_none());
        let v3 = HostBatchView::from_row_vector(&b2, None).expect("build view 3");
        assert_eq!(v3.cols_slice().as_ptr() as usize, cols_ptr_nested);
        assert_eq!(
            v3.sel_slice().expect("selection 3").as_ptr() as usize,
            sel_ptr1
        );
    })
    .join()
    .unwrap();
}

fn binary(left: Expr, op: BinaryOp, right: Expr, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

fn collect_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect();
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

#[test]
fn multi_batch_chained_filter_and_project_matches_canonical_evaluator() {
    // 16 batches of 2,048 rows (32,768 rows total) with NULLs and chained sparse/dense filters
    // to exercise `LaneFilterEval::out_indices` reuse, `HostBatchScratch`, and `RawAligned` TLS
    // slabs end-to-end.
    let batches: Vec<RowVector> = (0..16)
        .map(|i| make_test_batch(i as i64 * 2_048, 2_048, false))
        .collect();
    let input_schema = (*batches[0].schema).clone();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t".into(),
        Arc::new(MemoryTableSource::new("t", input_schema.clone(), batches)),
    );

    let out_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("c_plus", DataType::Int32, false),
    ]);

    // Filter 1 (dense -> sparse, < 25% pass): c >= 13 (4/17 ~= 23.5% pass, so Filter 2 & 3
    // receive a sparse `SelectivityVector` and hit `LaneFilterEval`'s `sel_indices` +
    // `out_indices` TLS reuse path).
    let f1 = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", input_schema),
        }),
        predicate: binary(
            col("c"),
            BinaryOp::GtEq,
            lit(ScalarValue::Int32(13)),
            DataType::Boolean,
        ),
    };
    // Filter 2 (sparse on top of Filter 1): b > 10.0 AND a >= 500
    let f2 = PhysicalPlan::Filter {
        input: Box::new(f1),
        predicate: binary(
            binary(
                col("b"),
                BinaryOp::Gt,
                lit(ScalarValue::Float64(10.0)),
                DataType::Boolean,
            ),
            BinaryOp::And,
            binary(
                col("a"),
                BinaryOp::GtEq,
                lit(ScalarValue::Int64(500)),
                DataType::Boolean,
            ),
            DataType::Boolean,
        ),
    };
    // Filter 3 (second chained sparse filter -> reuses `out_indices` TLS scratch): c < 16
    let f3 = PhysicalPlan::Filter {
        input: Box::new(f2),
        predicate: binary(
            col("c"),
            BinaryOp::Lt,
            lit(ScalarValue::Int32(16)),
            DataType::Boolean,
        ),
    };
    let phys = PhysicalPlan::Project {
        input: Box::new(f3),
        exprs: vec![
            col("a"),
            binary(
                col("b"),
                BinaryOp::Mul,
                lit(ScalarValue::Float64(1.25)),
                DataType::Float64,
            ),
            binary(
                col("c"),
                BinaryOp::Add,
                lit(ScalarValue::Int32(100)),
                DataType::Int32,
            ),
        ],
        schema: out_schema.clone(),
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let coord = Coordinator::default();

    let (prim_batches, _) = coord.execute_plan(&phys, &cfg, &catalog).unwrap();
    let prim_rows = collect_rows(&out_schema, &prim_batches);
    assert!(
        prim_rows.len() > 1_000,
        "expected substantial surviving rows across 16 batches, got {}",
        prim_rows.len()
    );

    // Exact ground-truth oracle computed directly in Rust.
    let mut expected = Vec::new();
    for b_idx in 0..16i64 {
        let base = b_idx * 2_048;
        for i in 0..2_048usize {
            let not_null = i % 13 != 0;
            let a = base + i as i64;
            let b = (a % 100) as f64 * 0.5;
            let c = (a % 17) as i32;
            if c >= 13 && not_null && b > 10.0 && a >= 500 && c < 16 {
                expected.push(vec![
                    ScalarValue::Int64(a),
                    ScalarValue::Float64(b * 1.25),
                    ScalarValue::Int32(c + 100),
                ]);
            }
        }
    }
    expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(prim_rows, expected);

    // Compare against an independent single-driver run (different thread pool & batch schedule).
    let cfg_1 = ExecutionConfig::default().with_num_drivers(1);
    let (single_batches, _) = coord.execute_plan(&phys, &cfg_1, &catalog).unwrap();
    assert_eq!(prim_rows, collect_rows(&out_schema, &single_batches));
}

fn grouped_filter_project(schema: &Schema, project: Expr) -> PhysicalPlan {
    let filter = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        predicate: goose_ir::binary(col("x"), BinaryOp::GtEq, lit(0_i64)),
    };
    PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(filter),
            exprs: vec![project],
            schema: schema.clone(),
        }),
        group_exprs: vec![col("x")],
        aggr_exprs: vec![count_star()],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("n", DataType::Int64, false),
        ]),
    }
}

#[test]
fn unqualified_scan_fuses_filter_project_and_grouping() {
    // The timeline observer is process-wide. Capture only these two plans in a child.
    const CHILD: &str = "GOOSE_TEST_FUSION_TRACE";
    if GlobalContext::current().env_var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unqualified_scan_fuses_filter_project_and_grouping",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let trace = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{trace}");
        let ops: Vec<_> = trace
            .lines()
            .filter_map(|s| s.strip_prefix("op "))
            .collect();
        // HashAggregate would also appear if the fused sink replayed its input.
        assert_eq!(
            ops,
            [
                "Filter 3",
                "Project 2",
                "Filter 3",
                "Project 2",
                "HashAggregate 2",
                "FusedFilterProject 3",
                "FusedPrimitivesAgg 3",
            ]
        );
        return;
    }
    assert!(
        goose_ir::timeline::install(Observer {
            current_operator: || None,
            timestamp: || 0,
            operator_cost: |_| None,
            event: |event| {
                if let Event::Enter(Activity::Compute { operator, rows, .. }) = event
                    && matches!(
                        operator,
                        "Filter"
                            | "Project"
                            | "HashAggregate"
                            | "FusedFilterProject"
                            | "FusedPrimitivesAgg"
                    )
                {
                    eprintln!("op {operator} {rows}");
                }
            },
        })
        .is_ok()
    );

    // Scan binding adds a table qualifier. The memory source and references omit it.
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let plan = grouped_filter_project(&schema, col_ref(schema.field(0)) + lit(1_i64));
    let PhysicalPlan::HashAgg { input, .. } = &plan else {
        unreachable!()
    };
    let values = [-1, 7, 7].into_iter().map(ScalarValue::Int64).collect();
    let batch = row_batch(&schema, &[values]);
    let source = MemoryTableSource::new("t", schema, vec![batch]);
    let tables = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
    for enabled in ["0", "1"] {
        let _guard = GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", enabled)
            .build()
            .enter();
        let cfg = ExecutionConfig::default().with_num_drivers(1);
        let ctx = ExecutionContext::local(&cfg, &tables);
        let (projected, _) = execute_physical_plan(input, &ctx).unwrap();
        assert_eq!(
            batches_to_rows(&projected),
            vec![vec![ScalarValue::Int64(8)]; 2]
        );
        let (grouped, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            batches_to_rows(&grouped),
            vec![vec![ScalarValue::Int64(8), ScalarValue::Int64(2)]]
        );
    }
}

#[test]
fn fused_group_growth_replays_only_unconsumed_rows() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let plan = grouped_filter_project(&schema, col("x"));
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1024)
        .with_morsel_size(1024);
    let host = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .env("GOOSE_FLOW_SAMPLE_MS", "10")
        .env("GOOSE_FLOW_SAMPLE_OUT", "discard")
        .build();
    host.set_extension(Arc::new(FlowSink {
        open: |_| Ok(Box::new(std::io::sink())),
    }));
    let _guard = host.enter();
    // At 64 KiB the final stream exceeds a producer's share but fits after
    // the table retires. At 48 KiB growth is denied before a tile commits.
    for (kib, selective) in [(96, false), (64, false), (48, false), (48, true)] {
        let values: Vec<_> = (0..1024)
            .map(|i| {
                if selective && i % 8 == 0 {
                    -1
                } else {
                    i * 100_003
                }
            })
            .map(ScalarValue::Int64)
            .collect();
        let expected: Vec<_> = values
            .iter()
            .filter(|x| **x != ScalarValue::Int64(-1))
            .map(|x| vec![x.clone(), ScalarValue::Int64(1)])
            .collect();
        let input = values.len() as u64;
        let kept = expected.len() as u64;
        let batch = row_batch(&schema, &[values]);
        let source = MemoryTableSource::new("t", schema.clone(), vec![batch]);
        let tables = HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);

        let dir = tempfile::tempdir().unwrap();
        let budget = FailAfterNBytes::new(kib * 1024);
        let ctx = ExecutionContext::local(&cfg, &tables)
            .with_memory_pool(budget.pool())
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())));
        let (out, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        let mut rows = batches_to_rows(&out);
        rows.sort_unstable();
        assert_eq!(rows, expected);
        drop((out, ctx));
        budget.assert_clean();
        assert_eq!(
            profile.spilled_bytes > 0,
            kib == 48,
            "{kib} KiB, selective={selective}"
        );
        let root = profile.root.unwrap();
        let project = &root.children[0].metrics;
        let filter = &root.children[0].children[0].metrics;
        assert_eq!(root.metrics.rows_in, kept);
        assert_eq!((project.rows_in, project.rows_out), (kept, kept));
        assert_eq!((filter.rows_in, filter.rows_out), (input, kept));
        // The scan may reduce its read size under pressure. Each delivered batch
        // has survivors, even if the aggregate consumes it in two parts.
        let batches = root.children[0].children[0].children[0].metrics.batches_out;
        assert!(batches > 0);
        assert_eq!((filter.batches_in, filter.batches_out), (batches, batches));
        assert_eq!(
            (project.batches_in, project.batches_out),
            (batches, batches)
        );
        assert_eq!(root.metrics.batches_in, batches);
        assert_eq!(
            (filter.bytes_in, filter.output_bytes),
            (input * 8, kept * 8)
        );
        assert_eq!(project.bytes_in, project.output_bytes);
        assert_eq!(root.metrics.bytes_in, project.output_bytes);
        assert!((kept * 8..=input * 8).contains(&root.metrics.bytes_in));
    }
}
