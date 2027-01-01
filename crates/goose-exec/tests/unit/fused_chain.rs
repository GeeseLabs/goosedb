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

use std::sync::Arc;

use goose_exec::ProfileOperatorKind;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::operators::filter::FilterOp;
use goose_exec::test_utils::operators::project::ProjectOp;
use goose_exec::test_utils::primitives::tile::ChainStep;
use goose_exec::test_utils::primitives::tile::TileHarness;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_test_kit::fixtures::batches_to_rows;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn base_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn make_base_batch(rows: usize) -> RowVector {
    let schema = base_schema();
    let names = [
        "alpha",
        "bravo",
        "Alpine-long-string-over-12-bytes",
        "delta",
    ];
    let mut xs = Vec::with_capacity(rows);
    let mut ys = Vec::with_capacity(rows);
    let mut ns = Vec::with_capacity(rows);
    for r in 0..rows {
        xs.push(if r % 19 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((r as i64) - 10)
        });
        ys.push(if r % 23 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((r as i64 % 9) - 2)
        });
        ns.push(if r % 17 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(names[r % names.len()].to_owned())
        });
    }
    RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &xs).unwrap(),
            Vector::from_scalars(&DataType::Int64, &ys).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &ns).unwrap(),
        ],
    )
    .unwrap()
}

fn run_unfused(steps: &[ChainStep], mut batch: RowVector) -> Option<RowVector> {
    for step in steps {
        match step {
            ChainStep::Filter { op, .. } => batch = op.process(batch).unwrap()?,
            ChainStep::Project { op, .. } => batch = op.process(batch).unwrap(),
        }
    }
    Some(batch)
}

fn dummy_scan_profile() -> ExecutionProfileNode {
    ExecutionProfileNode {
        kind: ProfileOperatorKind::Other,
        rf_meta: Default::default(),
        operator: "Scan".into(),
        metrics: Default::default(),
        children: vec![],
    }
}

fn assert_profile_matches(fused: &ExecutionProfileNode, unfused: &ExecutionProfileNode) {
    assert_eq!(fused.kind, unfused.kind);
    assert_eq!(fused.operator, unfused.operator);
    assert_eq!(
        fused.metrics.rows_in, unfused.metrics.rows_in,
        "rows_in mismatch for {}",
        fused.operator
    );
    assert_eq!(
        fused.metrics.rows_out, unfused.metrics.rows_out,
        "rows_out mismatch for {}",
        fused.operator
    );
    assert_eq!(
        fused.metrics.batches_in, unfused.metrics.batches_in,
        "batches_in mismatch for {}",
        fused.operator
    );
    assert_eq!(
        fused.metrics.batches_out, unfused.metrics.batches_out,
        "batches_out mismatch for {}",
        fused.operator
    );
    assert_eq!(fused.children.len(), unfused.children.len());
    for (fc, uc) in fused.children.iter().zip(unfused.children.iter()) {
        assert_profile_matches(fc, uc);
    }
}

fn build_unfused_profile(steps: &[ChainStep]) -> ExecutionProfileNode {
    let mut node = dummy_scan_profile();
    for step in steps {
        node = match step {
            ChainStep::Filter { op, name } => ExecutionProfileNode {
                kind: ProfileOperatorKind::Filter,
                rf_meta: Default::default(),
                operator: name.clone(),
                metrics: op.metrics.snapshot(),
                children: vec![node],
            },
            ChainStep::Project { op, name } => ExecutionProfileNode {
                kind: ProfileOperatorKind::Project,
                rf_meta: Default::default(),
                operator: name.clone(),
                metrics: op.metrics.snapshot(),
                children: vec![node],
            },
        };
    }
    node
}

fn assert_rows_eq(actual: Option<RowVector>, expected: Option<RowVector>) {
    match (actual, expected) {
        (None, None) => {}
        (Some(a), Some(e)) => {
            assert_eq!(a.schema, e.schema);
            assert_eq!(batches_to_rows(&[a]), batches_to_rows(&[e]));
        }
        (a, e) => panic!(
            "presence mismatch: fused={} unfused={}",
            a.is_some(),
            e.is_some()
        ),
    }
}

#[test]
fn filter_filter_chain_matches_unfused_and_preserves_metrics() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = base_schema();

    for (thresh, pred1, pred2) in [
        // High selectivity -> exercises lazy SelectivityVector zero-copy output path.
        (
            0.25,
            binary(col("x"), BinaryOp::Gt, lit(-5_i64)),
            binary(col("y"), BinaryOp::GtEq, lit(-1_i64)),
        ),
        // Low selectivity -> exercises compacted output path.
        (
            0.75,
            binary(col("x"), BinaryOp::Gt, lit(120_i64)),
            binary(
                binary(col("y"), BinaryOp::Mod, lit(3_i64)),
                BinaryOp::Eq,
                lit(0_i64),
            ),
        ),
    ] {
        let make_steps = || {
            vec![
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        pred1.clone(),
                        &schema,
                        thresh,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter1".into(),
                },
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        pred2.clone(),
                        &schema,
                        thresh,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter2".into(),
                },
            ]
        };

        let batch = make_base_batch(200);
        let unfused_steps = make_steps();
        let expected = run_unfused(&unfused_steps, batch.clone());

        let fused = TileHarness::try_compile(schema.clone(), make_steps(), host.clone())
            .expect("Filter -> Filter must fuse");
        let actual = fused.process(batch).unwrap();

        assert_rows_eq(actual, expected);
        assert_profile_matches(
            &fused.profile_node(dummy_scan_profile()),
            &build_unfused_profile(&unfused_steps),
        );
    }
}

#[test]
fn project_filter_chain_keeps_computed_values_in_registers() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = base_schema();
    let proj_schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Int64, true),
        Field::new("up", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
    ]));

    let make_steps = |filter_pred: Expr| {
        vec![
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        binary(col("x"), BinaryOp::Add, col("y")),
                        scalar_fn(ScalarFunc::Upper, vec![col("name")]),
                        col("name"),
                    ],
                    &schema,
                    proj_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project1".into(),
            },
            ChainStep::Filter {
                op: FilterOp::new_compiled(
                    filter_pred,
                    &proj_schema,
                    0.5,
                    OperatorMetrics::new_arc(),
                ),
                name: "Filter1".into(),
            },
        ]
    };

    // Mixed fixed + string host-callout filter over projected outputs.
    let pred_partial = binary(
        binary(col("s"), BinaryOp::Gt, lit(40_i64)),
        BinaryOp::And,
        scalar_fn(ScalarFunc::Like, vec![col("up"), lit("A%")]),
    );
    // 0%-survival filter (verifies Project still attributes rows_out = N while Filter drops all).
    let pred_empty = binary(col("s"), BinaryOp::Gt, lit(10_000_i64));

    for pred in [pred_partial, pred_empty] {
        let batch = make_base_batch(160);
        let unfused_steps = make_steps(pred.clone());
        let expected = run_unfused(&unfused_steps, batch.clone());

        let fused = TileHarness::try_compile(schema.clone(), make_steps(pred), host.clone())
            .expect("Project -> Filter must fuse");
        let actual = fused.process(batch).unwrap();

        assert_rows_eq(actual, expected);
        assert_profile_matches(
            &fused.profile_node(dummy_scan_profile()),
            &build_unfused_profile(&unfused_steps),
        );
    }
}

#[test]
fn project_project_chain_handles_passthrough_constants_and_try_capture() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = base_schema();

    // 1. Pure pass-through / constant chain hits the zero-instruction zero-copy path.
    let mid_const = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("c", DataType::Int64, false),
    ]));
    let out_const = Arc::new(Schema::new(vec![
        Field::new("c", DataType::Int64, false),
        Field::new("n1", DataType::Utf8, true),
        Field::new("n2", DataType::Utf8, true),
    ]));
    let make_const_steps = || {
        vec![
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("name"), lit(7_i64)],
                    &schema,
                    mid_const.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "ProjectA".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("c"), col("name"), col("name")],
                    &mid_const,
                    out_const.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "ProjectB".into(),
            },
        ]
    };
    let batch = make_base_batch(140);
    let unfused_const = make_const_steps();
    let expected_const = run_unfused(&unfused_const, batch.clone());
    let fused_const = TileHarness::try_compile(schema.clone(), make_const_steps(), host.clone())
        .expect("pure pass-through Project -> Project must fuse");
    assert_eq!(
        fused_const.program_stats().0,
        0,
        "pure pass-through/constant Project+ chain must emit 0 tile instructions"
    );
    let actual_const = fused_const.process(batch.clone()).unwrap();
    assert_rows_eq(actual_const, expected_const);

    // 2. Computed Project -> Project(TRY(p0 DIV p1)) with register capture across dense & sparse.
    let mid_try = Arc::new(Schema::new(vec![
        Field::new("p0", DataType::Int64, true),
        Field::new("p1", DataType::Int64, true),
    ]));
    let out_try = Arc::new(Schema::new(vec![
        Field::new("q", DataType::Int64, true),
        Field::new("doubled", DataType::Int64, true),
    ]));
    let make_try_steps = || {
        vec![
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        binary(col("x"), BinaryOp::Add, lit(1_i64)),
                        binary(col("y"), BinaryOp::Sub, lit(1_i64)),
                    ],
                    &schema,
                    mid_try.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project1".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        Expr::Try(Box::new(binary(col("p0"), BinaryOp::IntDiv, col("p1")))),
                        binary(col("p0"), BinaryOp::Mul, lit(2_i64)),
                    ],
                    &mid_try,
                    out_try.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project2".into(),
            },
        ]
    };

    let sparse_rows: Vec<u32> = (0..140u32).filter(|r| r % 7 == 0).collect();
    let dense_bools: Vec<bool> = (0..140).map(|r| r % 3 != 0).collect();
    let variants = [
        batch.clone(),
        batch
            .clone()
            .with_selection(SelectivityVector::from_sorted_u32_indices(
                140,
                &sparse_rows,
            )),
        batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &dense_bools,
        ))),
    ];
    for input in variants {
        let unfused_steps = make_try_steps();
        let expected = run_unfused(&unfused_steps, input.clone());
        let fused = TileHarness::try_compile(schema.clone(), make_try_steps(), host.clone())
            .expect("Project -> Project(TRY) must fuse");
        let actual = fused.process(input).unwrap();
        assert_rows_eq(actual, expected);
        assert_profile_matches(
            &fused.profile_node(dummy_scan_profile()),
            &build_unfused_profile(&unfused_steps),
        );
    }
}

#[test]
fn interleaved_four_step_chain_preserves_semantics_profile_and_memory() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = base_schema();

    // Filter_1(x > 0) -> Project_1(100 DIV x AS ratio, y, name)
    //   -> Filter_2(ratio < 50) -> Project_2(ratio + y AS score, UPPER(name) AS tag, 99 AS k)
    // Row with x == 0 (index 10) is dropped by Filter_1 so Project_1's `100 DIV x` must NOT fault.
    let p1_schema = Arc::new(Schema::new(vec![
        Field::new("ratio", DataType::Int64, true),
        Field::new("y", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let p2_schema = Arc::new(Schema::new(vec![
        Field::new("score", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
        Field::new("k", DataType::Int64, false),
    ]));

    let make_steps = || {
        vec![
            ChainStep::Filter {
                op: FilterOp::new_compiled(
                    binary(col("x"), BinaryOp::Gt, lit(0_i64)),
                    &schema,
                    0.5,
                    OperatorMetrics::new_arc(),
                ),
                name: "Filter1".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        binary(lit(100_i64), BinaryOp::IntDiv, col("x")),
                        col("y"),
                        col("name"),
                    ],
                    &schema,
                    p1_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project1".into(),
            },
            ChainStep::Filter {
                op: FilterOp::new_compiled(
                    binary(col("ratio"), BinaryOp::Lt, lit(50_i64)),
                    &p1_schema,
                    0.5,
                    OperatorMetrics::new_arc(),
                ),
                name: "Filter2".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        binary(col("ratio"), BinaryOp::Add, col("y")),
                        scalar_fn(ScalarFunc::Upper, vec![col("name")]),
                        lit(99_i64),
                    ],
                    &p1_schema,
                    p2_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project2".into(),
            },
        ]
    };

    let batch = make_base_batch(220);
    let unfused_steps = make_steps();
    let expected = run_unfused(&unfused_steps, batch.clone());

    let pool = MemoryPool::new(8 << 20);
    let fused = TileHarness::try_compile(schema.clone(), make_steps(), host)
        .expect("4-step Filter -> Project -> Filter -> Project must fuse");
    let actual = {
        let _scope = pool.enter_eval_memory_scope();
        fused.process(batch).unwrap()
    };
    assert_eq!(goose_vector::eval_memory::held_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);

    assert_rows_eq(actual, expected);
    assert_profile_matches(
        &fused.profile_node(dummy_scan_profile()),
        &build_unfused_profile(&unfused_steps),
    );
}

#[test]
fn prefilter_and_dropped_project_errors_still_fire_in_fused_chain() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = base_schema();
    let mid_schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("bad", DataType::Int64, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));

    // Row 0 has x = 0 (dropped by x > 1000) and y = 0 (causes 100 DIV y in Project1).
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(0)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(0)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("z".into())]).unwrap(),
        ],
    )
    .unwrap();

    // Case 1: Project1(x, 100 DIV y) -> Filter1(x > 1000) -> Project2(x)
    let fused_pfp = TileHarness::try_compile(
        schema.clone(),
        vec![
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("x"), binary(lit(100_i64), BinaryOp::IntDiv, col("y"))],
                    &schema,
                    mid_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project1".into(),
            },
            ChainStep::Filter {
                op: FilterOp::new_compiled(
                    binary(col("x"), BinaryOp::Gt, lit(1000_i64)),
                    &mid_schema,
                    0.5,
                    OperatorMetrics::new_arc(),
                ),
                name: "Filter1".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("x")],
                    &mid_schema,
                    out_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project2".into(),
            },
        ],
        host.clone(),
    )
    .expect("Project -> Filter -> Project must fuse");
    let err = fused_pfp
        .process(batch.clone())
        .expect_err("pre-filter Project division by zero must fire");
    assert_eq!(err.code, ErrorCode::DivisionByZero);

    // Case 2: Project1(x, 100 DIV y) -> Project2(x) (no filters, bad column dropped)
    let fused_pp = TileHarness::try_compile(
        schema.clone(),
        vec![
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("x"), binary(lit(100_i64), BinaryOp::IntDiv, col("y"))],
                    &schema,
                    mid_schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project1".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![col("x")],
                    &mid_schema,
                    out_schema,
                    OperatorMetrics::new_arc(),
                ),
                name: "Project2".into(),
            },
        ],
        host,
    )
    .expect("Project -> Project with dropped fallible output must fuse");
    let err = fused_pp
        .process(batch)
        .expect_err("dropped fallible column in Project1 must still fire");
    assert_eq!(err.code, ErrorCode::DivisionByZero);
}

#[test]
fn live_tile_storage_is_bounded_by_expression_width() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    for depth in [8, 64, 320] {
        let steps = (0..depth)
            .map(|_| ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![binary(col("x"), BinaryOp::Add, lit(1_i64))],
                    &schema,
                    schema.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project".into(),
            })
            .collect();
        let program = TileHarness::try_compile(schema.clone(), steps, host.clone()).unwrap();
        // Each addition needs only the input, a shared constant and a distinct destination.
        let (_, registers) = program.program_stats();
        assert!(
            registers <= 3,
            "{depth} additions retained {registers} registers"
        );
        for n in [1, 63, 64, 65, 257] {
            let values: Vec<_> = (0..n)
                .map(|i| {
                    if i % 7 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(i)
                    }
                })
                .collect();
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
            )
            .unwrap();
            let output = program.process(batch).unwrap().unwrap();
            for (i, row) in batches_to_rows(&[output]).iter().enumerate() {
                let expected = if i % 7 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i as i64 + depth)
                };
                assert_eq!(row, &[expected]);
            }
        }
    }
}

#[test]
fn compressed_tiles_rebind_live_reads_and_faults_to_original_rows() {
    use ScalarValue::Int64;
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = Arc::new(Schema::from_fields([
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::new("sum", DataType::Int64, false),
        Field::new("ratio", DataType::Int64, false),
    ]));
    let program = |fault_at: i64| {
        let steps = vec![
            ChainStep::Filter {
                op: FilterOp::new_compiled(
                    binary(col("k"), BinaryOp::Gt, lit(0_i64)),
                    &schema,
                    0.5,
                    OperatorMetrics::new_arc(),
                ),
                name: "Filter".into(),
            },
            ChainStep::Project {
                op: ProjectOp::new_compiled(
                    vec![
                        col("k"),
                        col("k") + col("id"),
                        binary(lit(357_i64), BinaryOp::IntDiv, col("id") - lit(fault_at)),
                    ],
                    &schema,
                    output.clone(),
                    OperatorMetrics::new_arc(),
                ),
                name: "Project".into(),
            },
        ];
        TileHarness::try_compile(schema.clone(), steps, host.clone()).unwrap()
    };
    let run = program(1);
    let key = |i: usize| {
        if i.is_multiple_of(7) || (i / 64) % 17 == 13 {
            (i % 3) as i64 + 1
        } else {
            0
        }
    };
    for n in [65, 513, 959, 1931, 67] {
        let ids: Vec<_> = (0..n).map(|i| Int64(i as i64)).collect();
        for dict in [false, true] {
            let keys = if dict {
                Vector::from_dictionary(
                    AlignedBuffer::from_fn(n, |i| key(i) as u32),
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[Int64(0), Int64(1), Int64(2), Int64(3)],
                    )
                    .unwrap(),
                    None,
                )
                .unwrap()
            } else {
                let values: Vec<_> = (0..n).map(|i| Int64(key(i))).collect();
                Vector::from_scalars(&DataType::Int64, &values).unwrap()
            };
            let batch = RowVector::new(
                schema.clone(),
                vec![Vector::from_scalars(&DataType::Int64, &ids).unwrap(), keys],
            )
            .unwrap();
            for stride in [1, 2, 5] {
                let active: Vec<_> = (0..n).map(|i| i % stride == 0).collect();
                let selected = batch
                    .clone()
                    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&active)));
                let rows: Vec<_> = (0..n).filter(|&i| active[i] && key(i) > 0).collect();
                let expected: Vec<_> = rows
                    .iter()
                    .map(|&i| {
                        let id = i as i64;
                        vec![Int64(key(i)), Int64(key(i) + id), Int64(357 / (id - 1))]
                    })
                    .collect();
                let out = run.process(selected.clone()).unwrap().unwrap();
                assert_eq!(batches_to_rows(std::slice::from_ref(&out)), expected);
                if dict {
                    let (Vector::Dictionary(before), Vector::Dictionary(after)) =
                        (&batch.columns[1], &out.columns[0])
                    else {
                        panic!("lost dictionary on pass-through")
                    };
                    assert!(Arc::ptr_eq(&before.values, &after.values));
                }
                let last = *rows.last().unwrap() as i64;
                let err = program(last).process(selected).unwrap_err();
                assert_eq!(err.code, ErrorCode::DivisionByZero);
            }
        }
    }
}

#[test]
fn integer_predicate_masks_cover_the_sign_boundary_and_nulls() {
    use ScalarValue::Boolean;
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let words = [0, 1, i64::MAX as u64, 1 << 63, u64::MAX - 1, u64::MAX];
    let ops = [
        BinaryOp::Eq,
        BinaryOp::NotEq,
        BinaryOp::Lt,
        BinaryOp::LtEq,
        BinaryOp::Gt,
        BinaryOp::GtEq,
    ];
    for ty in [DataType::Int64, DataType::UInt64] {
        let schema = Arc::new(Schema::from_fields([
            Field::nullable("a", ty.clone()),
            Field::nullable("b", ty.clone()),
        ]));
        let output = Schema::new(
            (0..ops.len())
                .map(|i| Field::nullable(format!("p{i}"), DataType::Boolean))
                .collect(),
        );
        let program = TileHarness::try_compile(
            schema.clone(),
            vec![ChainStep::Project {
                op: ProjectOp::new_compiled(
                    ops.into_iter()
                        .map(|op| binary(col("a"), op, col("b")))
                        .collect(),
                    &schema,
                    Arc::new(output),
                    OperatorMetrics::new_arc(),
                ),
                name: "Comparisons".into(),
            }],
            host.clone(),
        )
        .unwrap();
        let encode = |value| {
            if ty == DataType::UInt64 {
                ScalarValue::UInt64(value)
            } else {
                ScalarValue::Int64(value as i64)
            }
        };
        let mut left = Vec::new();
        let mut right = Vec::new();
        let mut expected = Vec::new();
        for i in 0..259 {
            let a = words[i % 6];
            let b = words[(i / 6) % 6];
            let nullable = i % 11 == 0;
            left.push(if nullable {
                ScalarValue::Null(ty.clone())
            } else {
                encode(a)
            });
            right.push(encode(b));
            let ord = if ty == DataType::UInt64 {
                a.cmp(&b)
            } else {
                (a as i64).cmp(&(b as i64))
            };
            expected.push(if nullable {
                vec![ScalarValue::Null(DataType::Boolean); 6]
            } else {
                vec![
                    Boolean(ord.is_eq()),
                    Boolean(!ord.is_eq()),
                    Boolean(ord.is_lt()),
                    Boolean(ord.is_le()),
                    Boolean(ord.is_gt()),
                    Boolean(ord.is_ge()),
                ]
            });
        }
        let input = RowVector::new(
            schema,
            vec![
                Vector::from_scalars(&ty, &left).unwrap(),
                Vector::from_scalars(&ty, &right).unwrap(),
            ],
        )
        .unwrap();
        assert_eq!(
            batches_to_rows(&[program.process(input.clone()).unwrap().unwrap()]),
            expected
        );
        for (op, word) in ops.into_iter().zip(words) {
            let make = || {
                vec![ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("a"), op, Expr::Literal(encode(word))),
                        &input.schema,
                        0.75,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Immediate".into(),
                }]
            };
            let mask =
                TileHarness::try_compile(input.schema.clone(), make(), host.clone()).unwrap();
            assert_rows_eq(
                mask.process(input.clone()).unwrap(),
                run_unfused(&make(), input.clone()),
            );
        }
    }
}

#[test]
fn encoded_projections_keep_the_faulting_operation_when_slots_are_reused() {
    use ScalarValue::Int64;
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    let schema = Arc::new(Schema::from_fields([Field::new(
        "k",
        DataType::Int64,
        false,
    )]));
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_fn(130, |i| u32::from(i == 83)),
        Vector::from_scalars(&DataType::Int64, &[Int64(2), Int64(0)]).unwrap(),
        None,
    )
    .unwrap();
    for key in [Vector::new_constant(Int64(0), 130), dict] {
        let batch = RowVector::new(schema.clone(), vec![key]).unwrap();
        let steps = vec![ChainStep::Project {
            op: ProjectOp::new_compiled(
                vec![binary(lit(10_i64), BinaryOp::Mod, col("k")) + lit(9_i64)],
                &schema,
                schema.clone(),
                OperatorMetrics::new_arc(),
            ),
            name: "Modulo".into(),
        }];
        let plan = TileHarness::try_compile(schema.clone(), steps, host.clone()).unwrap();
        let err = plan.process(batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::DivisionByZero);
        assert_eq!(err.message, "Modulo by zero");
    }
}
