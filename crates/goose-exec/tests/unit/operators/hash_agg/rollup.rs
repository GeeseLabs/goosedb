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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;

use goose_exec::config::ExecutionConfig;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::engine::grouping::sink::AggregateSink;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::adaptive::DriverAggState;
use goose_exec::test_utils::operators::hash_agg::exec::HashAggExec;
use goose_exec::test_utils::operators::hash_agg::rollup::*;
use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::Vector;
#[test]
fn cascade_requires_distinct_tags_and_nested_prefixes() {
    let null = lit(ScalarValue::Null(DataType::Int64));
    let mut sets = vec![
        vec![col("a"), col("b"), lit(0i64), col("v")],
        vec![col("a"), null.clone(), lit(1i64), col("v")],
        vec![null.clone(), null.clone(), lit(3i64), col("v")],
    ];
    assert!(prefix_chain(&sets, 3));
    sets[2][2] = lit(1i64);
    assert!(!prefix_chain(&sets, 3));
    sets[2][2] = lit(3i64);
    sets[2][1] = col("b");
    assert!(!prefix_chain(&sets, 3));
}

#[test]
fn finalizes_unique_centered_moments_and_rejects_invalid_states() {
    use goose_exec::test_utils::operators::hash_agg::moments::Moments;

    let expr = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    // Decimal inputs use the Binary Moments wire path.
    let dec_schema = Schema::new(vec![Field::new("v", DataType::Decimal(20, 0), true)]);
    let dec_spec = AggSpec::from_expr(&expr, &dec_schema).unwrap();
    let mut moments = Moments::default();
    let mut states = vec![ScalarValue::Binary(moments.encode())];
    for v in [(1_i128 << 54) + 1, (1_i128 << 54) + 3] {
        let v = ScalarValue::Decimal128(v, 20, 0);
        assert!(moments.add_values(&v, &v));
        states.push(ScalarValue::Binary(moments.encode()));
    }
    let finish_bin = |states: &[ScalarValue]| {
        dec_spec
            .finalize_partial_column(&[Vector::from_scalars(&DataType::Binary, states).unwrap()])
    };
    let result = finish_bin(&states).unwrap();
    assert_eq!(result.get_scalar(0), ScalarValue::Null(DataType::Float64));
    assert_eq!(result.get_scalar(1), ScalarValue::Null(DataType::Float64));
    assert_eq!(result.get_scalar(2), ScalarValue::Float64(2.0_f64.sqrt()));
    assert!(finish_bin(&[ScalarValue::Null(DataType::Binary)]).is_err());
    assert!(finish_bin(&[ScalarValue::Binary(vec![0; 47])]).is_err());

    // Int64 inputs use the 4-column flat partial state path.
    let int_schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let int_spec = AggSpec::from_expr(&expr, &int_schema).unwrap();
    let i64_col = |vals: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, vals).unwrap();
    let f64_col = |vals: &[ScalarValue]| Vector::from_scalars(&DataType::Float64, vals).unwrap();
    let flat_res = int_spec
        .finalize_partial_column(&[
            i64_col(&[
                ScalarValue::Int64(0),
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
            ]),
            i64_col(&[
                ScalarValue::Int64(0),
                ScalarValue::Int64((1_i64 << 54) + 1),
                ScalarValue::Int64((1_i64 << 54) + 1),
            ]),
            f64_col(&[
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(1.0),
            ]),
            f64_col(&[
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(2.0),
            ]),
        ])
        .unwrap();
    assert_eq!(flat_res.get_scalar(0), ScalarValue::Null(DataType::Float64));
    assert_eq!(flat_res.get_scalar(1), ScalarValue::Null(DataType::Float64));
    assert_eq!(flat_res.get_scalar(2), ScalarValue::Float64(2.0_f64.sqrt()));
    // Negative count or null state must be rejected.
    assert!(
        int_spec
            .finalize_partial_column(&[
                i64_col(&[ScalarValue::Int64(-1)]),
                i64_col(&[ScalarValue::Int64(0)]),
                f64_col(&[ScalarValue::Float64(0.0)]),
                f64_col(&[ScalarValue::Float64(0.0)]),
            ])
            .is_err()
    );
    assert!(
        int_spec
            .finalize_partial_column(&[
                i64_col(&[ScalarValue::Null(DataType::Int64)]),
                i64_col(&[ScalarValue::Int64(0)]),
                f64_col(&[ScalarValue::Float64(0.0)]),
                f64_col(&[ScalarValue::Float64(0.0)]),
            ])
            .is_err()
    );
}

#[test]
fn finalizes_signed_sum_from_two_state_columns() {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let spec = AggSpec::from_expr(&goose_ir::sum(col("v")), &schema).unwrap();
    let vector = |values: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, values).unwrap();
    let null = ScalarValue::Null(DataType::Int64);
    let result = spec
        .finalize_partial_column(&[
            vector(&[ScalarValue::Int64(i64::MIN), null.clone()]),
            vector(&[ScalarValue::Int64(-1), null.clone()]),
        ])
        .unwrap();
    assert_eq!(result.get_scalar(0), ScalarValue::Int64(i64::MIN));
    assert_eq!(result.get_scalar(1), null);

    let overflow = spec
        .finalize_partial_column(&[
            vector(&[ScalarValue::Int64(i64::MIN)]),
            vector(&[ScalarValue::Int64(0)]),
        ])
        .unwrap_err();
    assert_eq!(overflow.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn finest_level_reuses_only_an_exact_column_permutation() {
    let mut columns = [0, 1, 2, 3];
    let desired = [2, 0, 3, 1];
    for (a, b) in permutation_swaps(&desired, columns.len()).unwrap() {
        columns.swap(a, b);
    }
    assert_eq!(columns, desired);
    assert_eq!(permutation_swaps(&[0, 1, 2], 3), Some(vec![]));
    assert_eq!(permutation_swaps(&[1, 0], 3), None);
    assert_eq!(permutation_swaps(&[0, 2, 2], 3), None);
    assert_eq!(permutation_swaps(&[3, 0, 1], 3), None);
}

#[test]
fn level0_grouped_matches_ungrouped_prefix_rollup() {
    use std::collections::BTreeMap;

    use goose_ir::sum;
    use goose_vector::SelectivityVector;

    let input_schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
        Field::new("v", DataType::Int64, true),
        Field::new("sum_hi", DataType::Int64, true),
    ]));
    let out_schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
    ]);

    let make_batch = |rows: &[(&str, Option<i32>, i64)], active: Option<&[bool]>| {
        let a = Vector::from_scalars(
            &DataType::Utf8,
            &rows
                .iter()
                .map(|(s, _, _)| {
                    if s.is_empty() {
                        ScalarValue::Null(DataType::Utf8)
                    } else {
                        ScalarValue::Utf8((*s).into())
                    }
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let b = Vector::from_scalars(
            &DataType::Int32,
            &rows
                .iter()
                .map(|(_, x, _)| x.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let v = Vector::from_scalars(
            &DataType::Int64,
            &rows
                .iter()
                .map(|(_, _, x)| ScalarValue::Int64(*x))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let hi = Vector::from_scalars(
            &DataType::Int64,
            &rows
                .iter()
                .map(|(_, _, x)| ScalarValue::Int64(*x >> 63))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let mut rv = RowVector::new(input_schema.clone(), vec![a, b, v, hi]).unwrap();
        if let Some(mask) = active {
            rv.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(mask)));
        }
        rv
    };

    // Distinct finest-level (a, b) keys across two batches (one with a selection vector).
    let batches = vec![
        make_batch(
            &[
                ("alpha_long_category", Some(1), 10),
                ("alpha_long_category", Some(2), 20),
                ("skipped_filtered_row", Some(9), 999),
                ("", Some(1), 5),
            ],
            Some(&[true, true, false, true]),
        ),
        make_batch(
            &[
                ("beta_long_category", Some(1), -30),
                ("beta_long_category", None, 40),
                ("", None, 7),
            ],
            None,
        ),
    ];

    let sets = vec![
        vec![col("a"), col("b"), lit(0i64), col("v"), col("sum_hi")],
        vec![
            col("a"),
            lit(ScalarValue::Null(DataType::Int32)),
            lit(1i64),
            col("v"),
            col("sum_hi"),
        ],
        vec![
            lit(ScalarValue::Null(DataType::Utf8)),
            lit(ScalarValue::Null(DataType::Int32)),
            lit(3i64),
            col("v"),
            col("sum_hi"),
        ],
    ];
    let groups = vec![col("a"), col("b"), col("gid")];
    let args = vec![sum(col("v"))];
    let cfg = ExecutionConfig::default().with_num_drivers(2);

    let collect = |bs: Vec<RowVector>| -> BTreeMap<String, i64> {
        let mut map = BTreeMap::new();
        for b in bs {
            for r in 0..b.num_rows {
                let key = format!(
                    "{:?}|{:?}|{:?}",
                    b.column(0).get_scalar(r),
                    b.column(1).get_scalar(r),
                    b.column(2).get_scalar(r)
                );
                let ScalarValue::Int64(val) = b.column(3).get_scalar(r) else {
                    panic!("expected Int64 sum");
                };
                assert!(map.insert(key, val).is_none());
            }
        }
        map
    };

    let run = |rows: Vec<RowVector>, grouped, pool: Option<&Arc<MemoryPool>>| {
        let mut buffer = SpillableBatchBuffer::new(
            pool.cloned(),
            None,
            OperatorMetrics::new_arc(),
            "RollupOutput",
        );
        execute(
            BatchStream::from_references(rows),
            (*input_schema).clone(),
            RollupPlan {
                sets: &sets,
                groups: &groups,
                args: &args,
                schema: &out_schema,
                defaults: &[],
                partial_result_types: None,
                prune: None,
                decode_slots: &[],
                level0_grouped: grouped,
            },
            RollupResources {
                config: &cfg,
                shard: None,
                pool,
                spill_runtime: None,
                cancel: RollupCancel::default(),
            },
            &mut buffer,
        )?;
        buffer.finish()?.into_batches()
    };
    let ungrouped = collect(run(batches.clone(), false, None).unwrap());
    let pool = MemoryPool::unbounded();
    let grouped = collect(run(batches.clone(), true, Some(&pool)).unwrap());
    assert!(pool.peak_bytes() > 0);
    assert_eq!(pool.reserved_bytes(), 0);
    // Without a spill runtime, a claimed batch that exceeds the budget is an error.
    let limited = MemoryPool::new(64);
    let err = run(batches, false, Some(&limited)).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded, "{err}");
    assert_eq!(limited.reserved_bytes(), 0);
    assert_eq!(grouped, ungrouped);
    assert_eq!(grouped.len(), 10); // 6 level-0 + 3 level-1 + 1 grand total
}

#[test]
fn cascading_rollup_uses_bounded_pool_limit_and_finishes_ingest() {
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let bounded = MemoryPool::new(4 * 1024 * 1024);
    let unbounded = MemoryPool::unbounded();
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    assert_eq!(
        rollup_memory_limit(Some(&bounded), &cfg),
        Some(4 * 1024 * 1024)
    );
    assert_eq!(rollup_memory_limit(Some(&unbounded), &cfg), None);

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let mut agg = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::count(col("c"))],
        &schema,
        HashAggMode::Final,
        Arc::clone(&schema),
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&unbounded));
    agg.enable_shared_partitions(
        &schema,
        2,
        rollup_memory_limit(Some(&unbounded), &cfg),
        false,
    );
    agg.size_rollup_partitions(40_000, 2);

    let mk_batch = |start: i64, len: usize| {
        let ks: Vec<_> = (start..start + len as i64)
            .map(ScalarValue::Int64)
            .collect();
        let cs = vec![ScalarValue::Int64(1); len];
        RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Int64, &cs).unwrap(),
            ],
        )
        .unwrap()
    };
    let batches = [mk_batch(0, 20_000), mk_batch(20_000, 20_000)];
    let input = BatchStream::from_references(batches.to_vec());
    let rows = AtomicUsize::new(0);
    let mut sink = AggregateSink::ordinary(Arc::new(agg), None, Some(unbounded.clone()));
    ingest_rollup_driver(
        &mut sink,
        &schema,
        &[0, 1],
        &input,
        Some(&unbounded),
        RollupCancel::default(),
        &rows,
    )
    .unwrap();
    let (state, charge) = sink.finish_ordinary().unwrap();
    assert_eq!(rows.into_inner(), 40_000);
    let DriverAggState::Radix(stage) = state else {
        panic!("expected radix driver state after exceeding local threshold");
    };
    let total_reserved = unbounded.reserved_bytes();
    assert!(total_reserved > 0);
    let driver_bytes = charge.bytes();
    drop(charge);
    let piece_reserved = unbounded.reserved_bytes();
    assert!(
        piece_reserved > 0 && driver_bytes < total_reserved,
        "finish_ingest must transfer radix partition reservations off the driver charge (total={total_reserved}, driver={driver_bytes}, pieces={piece_reserved})"
    );
    drop(stage);
    assert_eq!(unbounded.reserved_bytes(), 0);
}

#[test]
fn cascading_rollup_merges_four_col_centered_int_stddev_partials() {
    use std::collections::BTreeMap;

    const BASE: i64 = 1_i64 << 54;
    let agg_expr = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let raw_schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
        Field::new("v", DataType::Int64, true),
    ]);
    let spec = AggSpec::from_expr(&agg_expr, &raw_schema).unwrap();
    let state_fields = spec.partial_fields(0);
    assert_eq!(state_fields.len(), 4);

    let mut input_fields = vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
    ];
    input_fields.extend(state_fields.clone());
    let input_schema = Arc::new(Schema::new(input_fields));
    let out_schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("dev", DataType::Float64, true),
    ]);

    // Finest-level partial states (n, origin, mean, m2):
    // - ("x", 1): n=0 (all NULLs) -> NULL at level 0
    // - ("x", 2): n=1, [BASE + 1] -> NULL at level 0
    // - ("x", 3): n=1, [BASE + 3] -> NULL at level 0; merges with ("x", 2) at ("x", NULL) ->
    //   sqrt(2)
    // - ("y", 1): n=2, [BASE + 5, BASE + 7] -> origin=BASE+5, mean=1.0, m2=2.0 -> sqrt(2)
    // Grand total (NULL, NULL): [BASE+1, BASE+3, BASE+5, BASE+7] -> sample stddev = sqrt(20 /
    // 3)
    let rows: Vec<(&str, i32, i64, i64, f64, f64)> = vec![
        ("x", 1, 0, 0, 0.0, 0.0),
        ("x", 2, 1, BASE + 1, 0.0, 0.0),
        ("x", 3, 1, BASE + 3, 0.0, 0.0),
        ("y", 1, 2, BASE + 5, 1.0, 2.0),
    ];
    let mk_str = |vals: Vec<&str>| {
        Vector::from_scalars(
            &DataType::Utf8,
            &vals
                .into_iter()
                .map(|s| ScalarValue::Utf8(s.into()))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let mk_i32 = |vals: Vec<i32>| {
        Vector::from_scalars(
            &DataType::Int32,
            &vals.into_iter().map(ScalarValue::Int32).collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let mk_i64 = |vals: Vec<i64>| {
        Vector::from_scalars(
            &DataType::Int64,
            &vals.into_iter().map(ScalarValue::Int64).collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let mk_f64 = |vals: Vec<f64>| {
        Vector::from_scalars(
            &DataType::Float64,
            &vals
                .into_iter()
                .map(ScalarValue::Float64)
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let batch = RowVector::new(
        input_schema.clone(),
        vec![
            mk_str(rows.iter().map(|r| r.0).collect()),
            mk_i32(rows.iter().map(|r| r.1).collect()),
            mk_i64(rows.iter().map(|r| r.2).collect()),
            mk_i64(rows.iter().map(|r| r.3).collect()),
            mk_f64(rows.iter().map(|r| r.4).collect()),
            mk_f64(rows.iter().map(|r| r.5).collect()),
        ],
    )
    .unwrap();

    let state_cols: Vec<Expr> = state_fields.iter().map(|f| col(&f.name)).collect();
    let make_set = |a: Expr, b: Expr, gid: i64| {
        let mut v = vec![a, b, lit(gid)];
        v.extend(state_cols.clone());
        v
    };
    let sets = vec![
        make_set(col("a"), col("b"), 0),
        make_set(col("a"), lit(ScalarValue::Null(DataType::Int32)), 1),
        make_set(
            lit(ScalarValue::Null(DataType::Utf8)),
            lit(ScalarValue::Null(DataType::Int32)),
            3,
        ),
    ];
    let groups = vec![col("a"), col("b"), col("gid")];
    let mut buffer = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "Out");
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    execute(
        BatchStream::from_references(vec![batch]),
        (*input_schema).clone(),
        RollupPlan {
            sets: &sets,
            groups: &groups,
            args: std::slice::from_ref(&agg_expr),
            schema: &out_schema,
            defaults: &[],
            partial_result_types: None,
            prune: None,
            decode_slots: &[],
            level0_grouped: true,
        },
        RollupResources {
            config: &cfg,
            shard: None,
            pool: None,
            spill_runtime: None,
            cancel: RollupCancel::default(),
        },
        &mut buffer,
    )
    .unwrap();
    let out_batches = buffer.finish().unwrap().into_batches().unwrap();
    let mut got = BTreeMap::new();
    for b in out_batches {
        for r in 0..b.num_rows {
            let key = format!(
                "{:?}|{:?}|{:?}",
                b.column(0).get_scalar(r),
                b.column(1).get_scalar(r),
                b.column(2).get_scalar(r),
            );
            assert!(got.insert(key, b.column(3).get_scalar(r)).is_none());
        }
    }
    assert_eq!(got.len(), 7);
    let expect_opt = |key: &str, want: Option<f64>| match (got.get(key).unwrap(), want) {
        (ScalarValue::Null(DataType::Float64), None) => {}
        (ScalarValue::Float64(v), Some(w)) => assert_eq!(*v, w, "{key}"),
        (other, _) => panic!("{key}: unexpected {other:?}, want {want:?}"),
    };
    expect_opt("Utf8(\"x\")|Int32(1)|Int64(0)", None);
    expect_opt("Utf8(\"x\")|Int32(2)|Int64(0)", None);
    expect_opt("Utf8(\"x\")|Int32(3)|Int64(0)", None);
    expect_opt("Utf8(\"y\")|Int32(1)|Int64(0)", Some(2.0_f64.sqrt()));
    expect_opt("Utf8(\"x\")|Null(Int32)|Int64(1)", Some(2.0_f64.sqrt()));
    expect_opt("Utf8(\"y\")|Null(Int32)|Int64(1)", Some(2.0_f64.sqrt()));
    expect_opt(
        "Null(Utf8)|Null(Int32)|Int64(3)",
        Some((20.0_f64 / 3.0).sqrt()),
    );
}

#[test]
fn cascading_rollup_decodes_dictionary_slots_during_parallel_emit() {
    let labels = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
            ScalarValue::Utf8("Books_Long_Category_Name".into()),
        ],
    )
    .unwrap();
    let encoded_schema = Arc::new(Schema::new(vec![
        Field::new("cat", DataType::UInt8, true),
        Field::new("sub", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let plain_schema = Arc::new(Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("sub", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("sub", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]));
    let sets = vec![
        vec![col("cat"), col("sub"), lit(0i64), col("v")],
        vec![
            col("cat"),
            Expr::Literal(ScalarValue::Null(DataType::Int64)),
            lit(1i64),
            col("v"),
        ],
        vec![
            Expr::Literal(ScalarValue::Null(DataType::Utf8)),
            Expr::Literal(ScalarValue::Null(DataType::Int64)),
            lit(3i64),
            col("v"),
        ],
    ];
    let groups = vec![col("cat"), col("sub"), col("gid")];
    let args = vec![goose_ir::count(col("v"))];
    let enc_batch = RowVector::new(
        Arc::clone(&encoded_schema),
        vec![
            Vector::from_scalars(
                &DataType::UInt8,
                &[
                    ScalarValue::UInt8(0),
                    ScalarValue::UInt8(0),
                    ScalarValue::UInt8(1),
                    ScalarValue::Null(DataType::UInt8),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(30),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(7),
                    ScalarValue::Int64(11),
                    ScalarValue::Int64(13),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let plain_batch = RowVector::new(
        Arc::clone(&plain_schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
                    ScalarValue::Utf8("Electronics_Long_Category_Name".into()),
                    ScalarValue::Utf8("Books_Long_Category_Name".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
            enc_batch.column(1).clone(),
            enc_batch.column(2).clone(),
        ],
    )
    .unwrap();

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let pool = MemoryPool::unbounded();
    let mut enc_out = SpillableBatchBuffer::new(
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "RollupOut",
    );
    execute(
        BatchStream::from_references(vec![enc_batch]),
        (*encoded_schema).clone(),
        RollupPlan {
            sets: &sets,
            groups: &groups,
            args: &args,
            schema: &out_schema,
            defaults: &[],
            partial_result_types: None,
            prune: None,
            decode_slots: &[Some(labels.clone()), None, None],
            level0_grouped: true,
        },
        RollupResources {
            config: &cfg,
            shard: None,
            pool: Some(&pool),
            spill_runtime: None,
            cancel: RollupCancel::default(),
        },
        &mut enc_out,
    )
    .unwrap();
    let enc_batches = enc_out.finish().unwrap().into_batches().unwrap();
    // Verify dictionary-backed columns share the exact `labels` Arc on non-null levels.
    let mut saw_dict = false;
    for b in &enc_batches {
        if let Vector::Dictionary(d) = b.column(0) {
            assert!(d.values.to_vector().shares_storage(&labels));
            saw_dict = true;
        }
    }
    assert!(saw_dict);

    let mut plain_out =
        SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "RollupPlain");
    execute(
        BatchStream::from_references(vec![plain_batch]),
        (*plain_schema).clone(),
        RollupPlan {
            sets: &sets,
            groups: &groups,
            args: &args,
            schema: &out_schema,
            defaults: &[],
            partial_result_types: None,
            prune: None,
            decode_slots: &[],
            level0_grouped: true,
        },
        RollupResources {
            config: &cfg,
            shard: None,
            pool: None,
            spill_runtime: None,
            cancel: RollupCancel::default(),
        },
        &mut plain_out,
    )
    .unwrap();
    let plain_batches = plain_out.finish().unwrap().into_batches().unwrap();

    let collect = |bs: &[RowVector]| {
        let mut rows: Vec<_> = bs
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        rows
    };
    assert_eq!(collect(&enc_batches), collect(&plain_batches));
    assert_eq!(collect(&enc_batches).len(), 8); // 4 level-0 + 3 level-1 + 1 grand total
    drop(enc_batches);
    assert_eq!(pool.reserved_bytes(), 0);
}

/// `(k, j, c)` rows with a unique finest key and `groups` distinct prefixes, plus
/// the three-level rollup that merges `c` as a COUNT partial state.
fn count_rollup(rows: usize, groups: usize) -> (Vec<RowVector>, Schema, Vec<Vec<Expr>>) {
    let input = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("j", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let column = |f: &dyn Fn(i64) -> i64, range: std::ops::Range<usize>| {
        let values = range
            .map(|i| ScalarValue::Int64(f(i as i64)))
            .collect::<Vec<_>>();
        Vector::from_scalars(&DataType::Int64, &values).unwrap()
    };
    let batches = (0..rows)
        .step_by(4096)
        .map(|start| {
            let range = start..(start + 4096).min(rows);
            RowVector::new(
                Arc::clone(&input),
                vec![
                    column(&|i| i % groups as i64, range.clone()),
                    column(&|i| i, range.clone()),
                    column(&|_| 1, range),
                ],
            )
            .unwrap()
        })
        .collect();
    let null = lit(ScalarValue::Null(DataType::Int64));
    let sets = vec![
        vec![col("k"), col("j"), lit(0i64), col("c")],
        vec![col("k"), null.clone(), lit(1i64), col("c")],
        vec![null.clone(), null, lit(3i64), col("c")],
    ];
    (batches, (*input).clone(), sets)
}

fn run_count_rollup(
    batches: Vec<RowVector>,
    input: &Schema,
    sets: &[Vec<Expr>],
    drivers: usize,
    pool: Option<&Arc<MemoryPool>>,
    runtime: Option<&Arc<dyn goose_vector::SpillRuntime>>,
    cancel: RollupCancel<'_>,
) -> exn::Result<std::collections::BTreeMap<i64, (usize, i64)>, ExecError> {
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("j", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
    ]);
    let mut output = SpillableBatchBuffer::new(
        pool.cloned(),
        runtime.cloned(),
        OperatorMetrics::new_arc(),
        "RollupOutput",
    );
    let cfg = ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_batch_size(1024);
    execute(
        BatchStream::from_references(batches),
        input.clone(),
        RollupPlan {
            sets,
            groups: &[col("k"), col("j"), col("gid")],
            args: &[goose_ir::count(col("c"))],
            schema: &out_schema,
            defaults: &[],
            partial_result_types: None,
            prune: None,
            decode_slots: &[],
            level0_grouped: false,
        },
        RollupResources {
            config: &cfg,
            shard: None,
            pool,
            spill_runtime: runtime,
            cancel,
        },
        &mut output,
    )?;
    // Per level: number of groups and the total of their counts.
    let mut levels = std::collections::BTreeMap::new();
    let out = output.finish()?;
    while let Some(batch) = out.next_batch()? {
        for r in 0..batch.num_rows {
            let ScalarValue::Int64(gid) = batch.column(2).get_scalar(r) else {
                panic!("grouping id")
            };
            let ScalarValue::Int64(n) = batch.column(3).get_scalar(r) else {
                panic!("count")
            };
            let entry = levels.entry(gid).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += n;
        }
    }
    Ok(levels)
}

#[test]
fn cascading_rollup_spills_levels_under_a_bounded_pool() {
    const ROWS: usize = 120_000;
    let (batches, input, sets) = count_rollup(ROWS, 3000);
    let expected = std::collections::BTreeMap::from([
        (0, (ROWS, ROWS as i64)),
        (1, (3000, ROWS as i64)),
        (3, (1, ROWS as i64)),
    ]);
    let unbounded = run_count_rollup(
        batches.clone(),
        &input,
        &sets,
        2,
        None,
        None,
        RollupCancel::default(),
    )
    .unwrap();
    assert_eq!(unbounded, expected);
    for drivers in [1, 2] {
        let pool = MemoryPool::new(4 << 20);
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let runtime: Arc<dyn goose_vector::SpillRuntime> = scratch.clone();
        let got = run_count_rollup(
            batches.clone(),
            &input,
            &sets,
            drivers,
            Some(&pool),
            Some(&runtime),
            RollupCancel::default(),
        )
        .unwrap();
        assert_eq!(got, expected, "drivers={drivers}");
        assert!(runtime.bytes_spilled() > 0, "drivers={drivers}");
        assert_eq!(pool.reserved_bytes(), 0);
    }
    // The same budget without a spill runtime reports the overflow.
    let pool = MemoryPool::new(4 << 20);
    let err = run_count_rollup(
        batches,
        &input,
        &sets,
        1,
        Some(&pool),
        None,
        RollupCancel::default(),
    )
    .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded, "{err}");
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn cascading_rollup_observes_cancellation() {
    let (batches, input, sets) = count_rollup(10_000, 10);
    for parent in [false, true] {
        let flag = AtomicBool::new(true);
        let cancel = if parent {
            RollupCancel {
                cancelled: None,
                parent_cancelled: Some(&flag),
            }
        } else {
            RollupCancel {
                cancelled: Some(&flag),
                parent_cancelled: None,
            }
        };
        let pool = MemoryPool::unbounded();
        let err = run_count_rollup(batches.clone(), &input, &sets, 2, Some(&pool), None, cancel)
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Cancelled, "{err}");
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
