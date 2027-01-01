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
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::expr_compile::ExprCompiler;
use goose_exec::test_utils::operators::hash_agg::HashAggExec;
use goose_exec::test_utils::primitives::AggregateOutcome;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::lit;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MemoryTableSource;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

fn sorted_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows {
            rows.push(
                batch
                    .columns
                    .iter()
                    .map(|c| c.get_scalar(r))
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

fn run_ordinary(
    exec: &HashAggExec,
    batches: &[RowVector],
) -> Result<Vec<Vec<ScalarValue>>, ErrorCode> {
    let pool = MemoryPool::new(64 << 20);
    let mut state = exec.new_driver_state();
    let mut res = MemoryReservation::new(Some(pool), "dec64_ordinary");
    for batch in batches {
        exec.ingest_driver_batch(&mut state, batch, Some(&mut res))
            .map_err(|e| e.code)?;
        state.charge_to(&mut res).map_err(|e| e.code)?;
    }
    let out = exec
        .finalize_parallel(vec![state], 1, 4096)
        .map_err(|e| e.code)?;
    Ok(sorted_rows(&out))
}

fn run_fused(
    exec: &Arc<HashAggExec>,
    schema: &Schema,
    batches: &[RowVector],
) -> Result<Vec<Vec<ScalarValue>>, ErrorCode> {
    let pool = MemoryPool::new(64 << 20);
    let mut sink = exec
        .fused_sink(schema, Arc::clone(&pool))
        .expect("FusedAggPlan should compile");
    for batch in batches {
        sink.ingest(batch.clone(), None).map_err(|e| e.code)?;
    }
    assert!(matches!(
        sink.finish().map_err(|e| e.code)?,
        AggregateOutcome::Primitive(..)
    ));
    let config = ExecutionConfig::default().with_num_drivers(1);
    let tables = HashMap::new();
    let ctx = ExecutionContext::local(&config, &tables).with_memory_pool(pool);
    let out = exec
        .fused_merge(batches.to_vec(), &ctx)
        .map_err(|e| e.code)?;
    Ok(sorted_rows(&out))
}

fn make_q01_agg_parts(
    schema: &Schema,
    grouped: bool,
) -> (Vec<Expr>, Vec<Expr>, Arc<Schema>, Arc<HashAggExec>) {
    let qty = col_ref(schema.field(2));
    let ep = col_ref(schema.field(3));
    let disc = col_ref(schema.field(4));
    let tax = col_ref(schema.field(5));

    let one = lit(ScalarValue::Decimal128(100, 3, 2));
    let one_minus_d = Expr::BinaryExpr {
        left: Box::new(one.clone()),
        op: BinaryOp::Sub,
        right: Box::new(disc.clone()),
        data_type: DataType::Decimal(16, 2),
    };
    let disc_price = Expr::BinaryExpr {
        left: Box::new(ep.clone()),
        op: BinaryOp::Mul,
        right: Box::new(one_minus_d),
        data_type: DataType::Decimal(32, 4),
    };
    let one_plus_t = Expr::BinaryExpr {
        left: Box::new(one),
        op: BinaryOp::Add,
        right: Box::new(tax),
        data_type: DataType::Decimal(16, 2),
    };
    let charge = Expr::BinaryExpr {
        left: Box::new(disc_price.clone()),
        op: BinaryOp::Mul,
        right: Box::new(one_plus_t),
        data_type: DataType::Decimal(38, 6),
    };

    let agg = |func: AggFunc, arg: Expr, dt: DataType| Expr::Aggregate {
        func,
        args: vec![arg],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type: dt,
        ignore_nulls: false,
        limit: None,
    };

    let group_exprs = if grouped {
        vec![col_ref(schema.field(0)), col_ref(schema.field(1))]
    } else {
        vec![]
    };
    let aggr_exprs = vec![
        agg(AggFunc::Sum, qty.clone(), DataType::Decimal(38, 2)),
        agg(AggFunc::Sum, ep.clone(), DataType::Decimal(38, 2)),
        agg(AggFunc::Sum, disc_price, DataType::Decimal(38, 4)),
        agg(AggFunc::Sum, charge, DataType::Decimal(38, 6)),
        agg(AggFunc::Avg, qty, DataType::Float64),
        agg(AggFunc::Avg, ep, DataType::Float64),
        agg(AggFunc::Avg, disc, DataType::Float64),
        count_star(),
    ];

    let mut out_fields = Vec::new();
    if grouped {
        out_fields.push(schema.field(0).clone());
        out_fields.push(schema.field(1).clone());
    }
    out_fields.extend([
        Field::nullable("sum_qty", DataType::Decimal(38, 2)),
        Field::nullable("sum_base_price", DataType::Decimal(38, 2)),
        Field::nullable("sum_disc_price", DataType::Decimal(38, 4)),
        Field::nullable("sum_charge", DataType::Decimal(38, 6)),
        Field::nullable("avg_qty", DataType::Float64),
        Field::nullable("avg_price", DataType::Float64),
        Field::nullable("avg_disc", DataType::Float64),
        Field::new("count_order", DataType::Int64, false),
    ]);
    let out_schema = Arc::new(Schema::new(out_fields));
    let exec = Arc::new(
        HashAggExec::new(
            group_exprs.clone(),
            &aggr_exprs,
            schema,
            HashAggMode::Single,
            Arc::clone(&out_schema),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );
    (group_exprs, aggr_exprs, out_schema, exec)
}

#[test]
fn dec64_narrow_wide_transitions_i64_min_and_nulls_match_ordinary() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("k1", DataType::Utf8, false),
            Field::new("k2", DataType::Utf8, false),
            Field::nullable("a", DataType::Decimal(38, 2)),
            Field::nullable("b", DataType::Decimal(15, 2)),
        ])
        .with_global_ids(),
    );

    let n = 160usize;
    let k1_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[ScalarValue::Utf8("A".into()), ScalarValue::Utf8("R".into())],
    )
    .unwrap();
    let k2_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[ScalarValue::Utf8("F".into()), ScalarValue::Utf8("O".into())],
    )
    .unwrap();
    let k1 = Vector::Dictionary(DictionaryVector {
        values: Arc::new(k1_vals.to_flat()),
        indices: AlignedBuffer::from_fn(n, |i| (i % 2) as u32),
        nulls: None,
    });
    let k2 = Vector::Dictionary(DictionaryVector {
        values: Arc::new(k2_vals.to_flat()),
        indices: AlignedBuffer::from_fn(n, |i| ((i / 2) % 2) as u32),
        nulls: None,
    });

    // Tile 0 (0..64): narrow Dec64; Tile 1 (64..128): includes i64::MIN and > 2^63 wide values;
    // Tile 2 (128..160): narrow Dec64 + NULLs.
    let mut a_nulls = MutableBitmap::new_all_set(n);
    let mut b_nulls = MutableBitmap::new_all_set(n);
    let mut a_vals = Vec::with_capacity(n);
    let mut b_vals = Vec::with_capacity(n);
    for i in 0..n {
        if i == 70 {
            a_vals.push(i128::from(i64::MIN));
            b_vals.push(5);
        } else if i == 80 {
            a_vals.push(10_i128.pow(22));
            b_vals.push(-10);
        } else if i == 90 {
            a_vals.push(-10_i128.pow(22));
            b_vals.push(7);
        } else if i == 135 {
            a_nulls.unset(i);
            a_vals.push(i128::MAX / 2);
            b_vals.push(3);
        } else if i == 140 {
            b_nulls.unset(i);
            a_vals.push(500);
            b_vals.push(999);
        } else {
            a_vals.push(((i as i128) - 80) * 100);
            b_vals.push((i % 11) as i128 - 5);
        }
    }
    let a = Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&a_vals),
        precision: 38,
        scale: 2,
        nulls: Some(a_nulls.freeze()),
    });
    let b = Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&b_vals),
        precision: 15,
        scale: 2,
        nulls: Some(b_nulls.freeze()),
    });
    let batch = RowVector::new(Arc::clone(&schema), vec![k1, k2, a, b]).unwrap();

    let a_expr = col_ref(schema.field(2));
    let b_expr = col_ref(schema.field(3));
    let sum_ab = Expr::BinaryExpr {
        left: Box::new(a_expr.clone()),
        op: BinaryOp::Add,
        right: Box::new(b_expr.clone()),
        data_type: DataType::Decimal(38, 2),
    };
    let prod_ab = Expr::BinaryExpr {
        left: Box::new(a_expr.clone()),
        op: BinaryOp::Mul,
        right: Box::new(b_expr.clone()),
        data_type: DataType::Decimal(38, 4),
    };
    let neg_a = Expr::UnaryExpr {
        op: goose_ir::UnaryOp::Neg,
        expr: Box::new(a_expr.clone()),
        data_type: DataType::Decimal(38, 2),
    };
    let cmp_lt = binary(a_expr, BinaryOp::Lt, b_expr);

    // Check scalar expressions directly via ExprCompiler against exact Rust reference.
    let prog = ExprCompiler::compile(
        &[sum_ab.clone(), prod_ab.clone(), neg_a, cmp_lt],
        &schema,
        None,
    )
    .unwrap();
    let cols = prog.eval(&batch).unwrap();
    for i in 0..n {
        if i == 135 || i == 140 {
            assert!(cols[0].is_null(i));
            assert!(cols[1].is_null(i));
            assert!(cols[3].is_null(i));
        } else {
            assert_eq!(
                cols[0].get_scalar(i),
                ScalarValue::Decimal128(a_vals[i] + b_vals[i], 38, 2)
            );
            assert_eq!(
                cols[1].get_scalar(i),
                ScalarValue::Decimal128(a_vals[i] * b_vals[i], 38, 4)
            );
            assert_eq!(
                cols[2].get_scalar(i),
                ScalarValue::Decimal128(-a_vals[i], 38, 2)
            );
            assert_eq!(
                cols[3].get_scalar(i),
                ScalarValue::Boolean(a_vals[i] < b_vals[i])
            );
        }
    }

    // Check both Global and Grouped fused aggregation parity.
    for grouped in [false, true] {
        let group_exprs = if grouped {
            vec![col_ref(schema.field(0)), col_ref(schema.field(1))]
        } else {
            vec![]
        };
        let aggr_exprs = vec![
            Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![sum_ab.clone()],
                order_by: vec![],
                distinct: false,
                filter: None,
                data_type: DataType::Decimal(38, 2),
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![prod_ab.clone()],
                order_by: vec![],
                distinct: false,
                filter: None,
                data_type: DataType::Decimal(38, 4),
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: AggFunc::Avg,
                args: vec![sum_ab.clone()],
                order_by: vec![],
                distinct: false,
                filter: None,
                data_type: DataType::Float64,
                ignore_nulls: false,
                limit: None,
            },
            count_star(),
        ];
        let mut out_fields = Vec::new();
        if grouped {
            out_fields.push(schema.field(0).clone());
            out_fields.push(schema.field(1).clone());
        }
        out_fields.extend([
            Field::nullable("s1", DataType::Decimal(38, 2)),
            Field::nullable("s2", DataType::Decimal(38, 4)),
            Field::nullable("a1", DataType::Float64),
            Field::new("cnt", DataType::Int64, false),
        ]);
        let exec = Arc::new(
            HashAggExec::new(
                group_exprs,
                &aggr_exprs,
                &schema,
                HashAggMode::Single,
                Arc::new(Schema::new(out_fields)),
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap(),
        );
        let expected = run_ordinary(&exec, std::slice::from_ref(&batch)).unwrap();
        let actual = run_fused(&exec, &schema, std::slice::from_ref(&batch)).unwrap();
        assert_eq!(actual, expected, "grouped={grouped} parity mismatch");
    }
}

#[test]
fn dec64_precision_overflow_and_masked_dead_branch() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("keep", DataType::Boolean, false),
            Field::new("x", DataType::Decimal(6, 2), false),
        ])
        .with_global_ids(),
    );
    // Row 0: 4999.99 (doubled = 9999.98 < 10^6), row 1: 5000.00 (doubled = 10000.00 >= 10^6).
    let keep = Vector::from_scalars(
        &DataType::Boolean,
        &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
    )
    .unwrap();
    let x = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[499_999, 500_000]),
        nulls: None,
    });
    let batch = RowVector::new(Arc::clone(&schema), vec![keep, x]).unwrap();

    let doubled = Expr::BinaryExpr {
        left: Box::new(col_ref(schema.field(1))),
        op: BinaryOp::Add,
        right: Box::new(col_ref(schema.field(1))),
        data_type: DataType::Decimal(6, 2),
    };
    let unmasked = ExprCompiler::compile_one(&doubled, &schema, None).unwrap();
    assert_eq!(
        unmasked.eval_one(&batch, None).unwrap_err().code,
        ErrorCode::Overflow
    );

    // Masked by CASE WHEN keep THEN x + x ELSE 0: row 1 is dead, row 0 = 999_998 < 10^6 succeeds.
    let guarded = Expr::Case {
        operand: None,
        when_then: vec![(col_ref(schema.field(0)), doubled)],
        else_expr: Some(Box::new(lit(ScalarValue::Decimal128(0, 6, 2)))),
        data_type: DataType::Decimal(6, 2),
    };
    let prog = ExprCompiler::compile_one(&guarded, &schema, None).unwrap();
    let out = prog.eval_one(&batch, None).unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Decimal128(999_998, 6, 2));
    assert_eq!(out.get_scalar(1), ScalarValue::Decimal128(0, 6, 2));
}

#[test]
fn dec64_batch_staging_large_batch_flush_mid_batch_growth_and_dict_lut_edge_cases() {
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("rf", DataType::Utf8, false),
            Field::new("ls", DataType::Utf8, false),
            Field::new("qty", DataType::Decimal(15, 2), false),
            Field::new("ep", DataType::Decimal(15, 2), false),
            Field::new("disc", DataType::Decimal(15, 2), false),
            Field::new("tax", DataType::Decimal(15, 2), false),
        ])
        .with_global_ids(),
    );

    // 1. > MAX_STAGED_ROWS (5,000 rows) + unused dictionary entries ("Z", "X"): verifies mid-batch
    //    flush and zero phantom 0-row groups.
    let n = 5_000usize;
    let rf_vals = Vector::from_scalars(
        &DataType::Utf8,
        &["A", "N", "R", "Z"].map(|s| ScalarValue::Utf8(s.into())),
    )
    .unwrap();
    let ls_vals = Vector::from_scalars(
        &DataType::Utf8,
        &["F", "O", "X"].map(|s| ScalarValue::Utf8(s.into())),
    )
    .unwrap();
    let rf = Vector::Dictionary(DictionaryVector {
        values: Arc::new(rf_vals.to_flat()),
        indices: AlignedBuffer::from_fn(n, |i| (i % 3) as u32),
        nulls: None,
    });
    let ls = Vector::Dictionary(DictionaryVector {
        values: Arc::new(ls_vals.to_flat()),
        indices: AlignedBuffer::from_fn(n, |i| ((i / 3) % 2) as u32),
        nulls: None,
    });
    let qty = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n, |i| ((i % 50) as i64 + 1) * 100),
        nulls: None,
    });
    let ep = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n, |i| ((i % 900) as i64 + 100) * 100),
        nulls: None,
    });
    let disc = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n, |i| (i % 11) as i64),
        nulls: None,
    });
    let tax = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(n, |i| (i % 9) as i64),
        nulls: None,
    });
    let batch = RowVector::new(Arc::clone(&schema), vec![rf, ls, qty, ep, disc, tax]).unwrap();

    for grouped in [false, true] {
        let (_, _, _, exec) = make_q01_agg_parts(&schema, grouped);
        let expected = run_ordinary(&exec, std::slice::from_ref(&batch)).unwrap();
        let actual = run_fused(&exec, &schema, std::slice::from_ref(&batch)).unwrap();
        assert_eq!(
            actual, expected,
            "Q01 grouped={grouped} >4096 rows mismatch"
        );
        if grouped {
            assert_eq!(actual.len(), 6);
        }
    }

    // The last dictionary pair is code 63. It first occurs in a tail
    // after several dense tiles, alongside hits and an unused pair.
    let mut tail = batch.slice(0, 197);
    let alphabet = Vector::from_scalars(
        &DataType::Utf8,
        &(0..8)
            .map(|i| ScalarValue::Utf8(format!("d{i}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    for key in 0..2 {
        tail.columns[key] = Vector::Dictionary(DictionaryVector {
            values: Arc::new(alphabet.to_flat()),
            indices: AlignedBuffer::from_fn(tail.num_rows, |i| {
                if i == 196 || i == 192 {
                    7
                } else {
                    ((i >> key) % 2) as u32
                }
            }),
            nulls: None,
        });
    }
    let selected =
        tail.clone()
            .with_selection(goose_vector::SelectivityVector::from_sorted_u32_indices(
                tail.num_rows,
                &(0..197).filter(|i| i % 3 != 0).collect::<Vec<_>>(),
            ));
    let (_, _, _, grouped) = make_q01_agg_parts(&schema, true);
    for batch in [tail, selected] {
        let expected = run_ordinary(&grouped, std::slice::from_ref(&batch)).unwrap();
        assert_eq!(expected.len(), 5);
        assert_eq!(run_fused(&grouped, &schema, &[batch]).unwrap(), expected);
    }

    // 2. End-to-end Filter -> HashAgg with SmallDictKeyLut (sparse active_mask).
    let filter_expr = binary(
        col_ref(schema.field(4)),
        BinaryOp::LtEq,
        lit(ScalarValue::Decimal128(5, 15, 2)),
    );
    let (group_exprs, aggr_exprs, out_schema, exec_grouped) = make_q01_agg_parts(&schema, true);
    let filter_prog = ExprCompiler::compile_filter(&filter_expr, &schema, None).unwrap();
    let sel = filter_prog.eval_filter(&batch).unwrap();
    let mut filtered_batch = batch.clone();
    filtered_batch.selection = Some(sel);
    let expected_filtered = run_ordinary(&exec_grouped, &[filtered_batch]).unwrap();

    let phys_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("q01_dec64", (*schema).clone()),
            }),
            predicate: filter_expr,
        }),
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Single,
        schema: (*out_schema).clone(),
    };
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "q01_dec64".to_owned(),
        Arc::new(MemoryTableSource::new(
            "q01_dec64",
            (*schema).clone(),
            vec![batch],
        )) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let (plan_out, _) =
        execute_physical_plan(&phys_plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(sorted_rows(&plan_out), expected_filtered);

    // 3. Mid-batch group growth past SMALL_GROUP_LIMIT (16): tiles 0..2 see 4 groups (staged), tile
    //    3 introduces 24 more distinct keys (> 16 groups -> flushes stage cleanly).
    let n_grow = 256usize;
    let rf_grow = Vector::from_scalars(
        &DataType::Utf8,
        &(0..n_grow)
            .map(|i| {
                let id = if i < 128 { i % 4 } else { i % 28 };
                ScalarValue::Utf8(format!("g{id:02}"))
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let ls_grow = Vector::from_scalars(
        &DataType::Utf8,
        &(0..n_grow)
            .map(|i| ScalarValue::Utf8(if i % 2 == 0 { "F" } else { "O" }.into()))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let mk_i64 = |f: fn(usize) -> i64| {
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n_grow, f),
            nulls: None,
        })
    };
    let grow_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            rf_grow,
            ls_grow,
            mk_i64(|i| ((i % 20) as i64 + 1) * 100),
            mk_i64(|i| ((i % 300) as i64 + 10) * 100),
            mk_i64(|i| (i % 10) as i64),
            mk_i64(|i| (i % 8) as i64),
        ],
    )
    .unwrap();
    let expected_grow = run_ordinary(&exec_grouped, std::slice::from_ref(&grow_batch)).unwrap();
    let actual_grow = run_fused(&exec_grouped, &schema, std::slice::from_ref(&grow_batch)).unwrap();
    assert_eq!(actual_grow, expected_grow);
    assert!(actual_grow.len() > 16);
}

#[test]
fn calendar_parts_feed_the_native_sink_on_sparse_and_nullable_input() {
    use goose_ir::ScalarFunc;
    use goose_ir::scalar_fn;
    use goose_ir::sum;
    let schema =
        Arc::new(Schema::from_fields([Field::nullable("d", DataType::Date32)]).with_global_ids());
    let values = (0..197)
        .map(|i| match i % 7 {
            0 => ScalarValue::Null(DataType::Date32),
            1 => ScalarValue::Date32(-1),
            2 => ScalarValue::Date32(goose_ir::days_from_civil(2000, 2, 29)),
            3 => ScalarValue::Date32(goose_ir::days_from_civil(1900, 3, 1)),
            4 => ScalarValue::Date32(goose_ir::days_from_civil(-100, 12, 31)),
            _ => ScalarValue::Date32(i - 73),
        })
        .collect::<Vec<_>>();
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Date32, &values).unwrap()],
    )
    .unwrap();
    let selected =
        batch
            .clone()
            .with_selection(goose_vector::SelectivityVector::from_sorted_u32_indices(
                batch.num_rows,
                &(0..197).filter(|i| i % 3 != 0).collect::<Vec<_>>(),
            ));
    let parts = [
        ScalarFunc::ExtractYear,
        ScalarFunc::ExtractMonth,
        ScalarFunc::ExtractDay,
    ]
    .map(|f| sum(scalar_fn(f, vec![col_ref(schema.field(0))])));
    let out_schema = Schema::from_fields(
        parts
            .iter()
            .enumerate()
            .map(|(i, expr)| Field::nullable(format!("s{i}"), expr.get_type())),
    )
    .with_global_ids();
    let exec = Arc::new(
        HashAggExec::new(
            vec![],
            &parts,
            &schema,
            HashAggMode::Single,
            Arc::new(out_schema),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );
    for input in [batch, selected] {
        let expected = run_ordinary(&exec, std::slice::from_ref(&input)).unwrap();
        assert_eq!(run_fused(&exec, &schema, &[input]).unwrap(), expected);
    }
}

#[test]
fn dec64_decimal_sum_near_i128_max_preserves_overflow_flag() {
    let schema = Arc::new(
        Schema::new(vec![Field::new("v", DataType::Decimal(38, 0), false)]).with_global_ids(),
    );
    let aggr_exprs = vec![Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![col_ref(schema.field(0))],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type: DataType::Decimal(38, 0),
        ignore_nulls: false,
        limit: None,
    }];
    let exec = Arc::new(
        HashAggExec::new(
            vec![],
            &aggr_exprs,
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(vec![Field::nullable(
                "s",
                DataType::Decimal(38, 0),
            )])),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );

    // Batch 1 pushes sum very close to i128::MAX using two valid Decimal(38, 0) values (< 10^38);
    // Batch 2 adds narrow Dec64 values that overflow i128::MAX and then cancel back via negative
    // values — prefix overflow must still be flagged while staying on the Primitive lane path.
    let half_a = 10_i128.pow(38) - 1;
    let half_b = (i128::MAX - 100) - half_a;
    assert!(half_b.unsigned_abs() < 10_u128.pow(38));
    let b1 = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&[half_a, half_b]),
            precision: 38,
            scale: 0,
            nulls: None,
        })],
    )
    .unwrap();
    let mut vals2 = vec![0_i128; 64];
    vals2[0] = 200; // pushes sum past i128::MAX
    vals2[1] = -200; // cancels back so net delta = 0
    let b2 = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&vals2),
            precision: 38,
            scale: 0,
            nulls: None,
        })],
    )
    .unwrap();

    let expected = run_ordinary(&exec, &[b1.clone(), b2.clone()]);
    let actual = run_fused(&exec, &schema, &[b1, b2]);
    assert_eq!(expected, Err(ErrorCode::Overflow));
    assert_eq!(actual, Err(ErrorCode::Overflow));
}

#[test]
fn dec64_try_preserves_negative_sign_for_captured_and_returned_decimals() {
    use goose_ir::UnaryOp;

    let dec10 = DataType::Decimal(10, 2);
    let schema = Arc::new(
        Schema::new(vec![
            Field::new("a", dec10.clone(), false),
            Field::new("b", dec10.clone(), false),
            Field::new("d", dec10.clone(), false),
            Field::new("flag", DataType::Boolean, false),
        ])
        .with_global_ids(),
    );

    let a_col = col_ref(schema.field(0));
    let b_col = col_ref(schema.field(1));
    let d_col = col_ref(schema.field(2));
    let flag_col = col_ref(schema.field(3));

    // `diff = a - b` is computed in the outer program (shared by output 0) so `TRY(diff * 2)`
    // and `TRY(diff / d)` capture the outer negative `Dec64` register directly.
    let diff = binary(a_col.clone(), BinaryOp::Sub, b_col);
    let two = Expr::Literal(ScalarValue::Decimal128(200, 10, 2));
    let try_captured_mul = Expr::Try(Box::new(binary(diff.clone(), BinaryOp::Mul, two)));
    // Division by zero on row 2 forces binary-split recursive `TRY` recovery while capturing
    // the same outer negative `Dec64` register (`Decimal / Decimal -> Float64`).
    let try_captured_div = Expr::Try(Box::new(binary(diff.clone(), BinaryOp::Div, d_col)));
    // Narrowing `CAST(diff AS DECIMAL(2, 2))` succeeds only on row 2 (`-0.75`) and overflows
    // rows 0/1/3 (`-1.00`, `-5.25`, `-5.00`), exercising recursive binary-split `TRY` recovery
    // that returns a negative `Dec64` `Wide128` result.
    let try_captured_cast = Expr::Try(Box::new(Expr::Cast {
        expr: Box::new(diff.clone()),
        data_type: DataType::Decimal(2, 2),
    }));
    // Inner negative `Dec64` produced inside `TRY(-a)` and written back to outer `ctx.regs`.
    let try_neg = Expr::Try(Box::new(Expr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(a_col),
        data_type: dec10.clone(),
    }));
    // `active == 0` `TRY(-a)` inside a false `CASE` arm followed by downstream decimal arithmetic.
    let zero_dec = Expr::Literal(ScalarValue::Decimal128(0, 10, 2));
    let one_dec = Expr::Literal(ScalarValue::Decimal128(100, 10, 2));
    let masked_try = binary(
        Expr::Case {
            operand: None,
            when_then: vec![(flag_col, try_neg.clone())],
            else_expr: Some(Box::new(zero_dec)),
            data_type: dec10,
        },
        BinaryOp::Add,
        one_dec,
    );

    let program = ExprCompiler::compile(
        &[
            diff,
            try_captured_mul,
            try_captured_div,
            try_captured_cast,
            try_neg,
            masked_try,
        ],
        &schema,
        None,
    )
    .unwrap();

    // Row 0: a=1.00, b=2.00 => diff=-1.00, diff*2=-2.0000, diff/1.00=-1.0, -a=-1.00
    // Row 1: a=3.50, b=8.75 => diff=-5.25, diff*2=-10.5000, diff/2.00=-2.625, -a=-3.50
    // Row 2: a=0.25, b=1.00 => diff=-0.75, diff*2=-1.5000, diff/0.00=NULL, -a=-0.25
    // Row 3: a=-4.00, b=1.00 => diff=-5.00, diff*2=-10.0000, diff/-2.00=2.5, -a=4.00
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[100, 350, 25, -400]),
                precision: 10,
                scale: 2,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[200, 875, 100, 100]),
                precision: 10,
                scale: 2,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[100, 200, 0, -200]),
                precision: 10,
                scale: 2,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Boolean {
                values: goose_vector::Bitmap::from_bools(&[false, false, false, false]),
                nulls: None,
            }),
        ],
    )
    .unwrap();

    let out = program.eval(&batch).unwrap();
    let got_mul: Vec<ScalarValue> = (0..4).map(|r| out[1].get_scalar(r)).collect();
    assert_eq!(
        got_mul,
        vec![
            ScalarValue::Decimal128(-20000, 21, 4),
            ScalarValue::Decimal128(-105000, 21, 4),
            ScalarValue::Decimal128(-15000, 21, 4),
            ScalarValue::Decimal128(-100000, 21, 4),
        ],
        "TRY(captured_negative_dec64 * 2) must preserve negative sign"
    );

    // `TRY(diff / d)` with row 2 div-by-zero recovers cleanly and preserves negative signs.
    assert_eq!(out[2].get_scalar(0), ScalarValue::Float64(-1.0));
    assert_eq!(out[2].get_scalar(1), ScalarValue::Float64(-2.625));
    assert!(
        out[2].get_scalar(2).is_null(),
        "div-by-zero row must become NULL"
    );
    assert_eq!(out[2].get_scalar(3), ScalarValue::Float64(2.5));

    // `TRY(CAST(diff AS DECIMAL(2, 2)))` overflows rows 0, 1, 3 and returns `-0.75` on row 2.
    assert!(out[3].get_scalar(0).is_null());
    assert!(out[3].get_scalar(1).is_null());
    assert_eq!(
        out[3].get_scalar(2),
        ScalarValue::Decimal128(-75, 2, 2),
        "TRY binary-split Wide128 return must preserve negative Dec64 sign"
    );
    assert!(out[3].get_scalar(3).is_null());

    let got_neg: Vec<ScalarValue> = (0..4).map(|r| out[4].get_scalar(r)).collect();
    assert_eq!(
        got_neg,
        vec![
            ScalarValue::Decimal128(-100, 10, 2),
            ScalarValue::Decimal128(-350, 10, 2),
            ScalarValue::Decimal128(-25, 10, 2),
            ScalarValue::Decimal128(400, 10, 2),
        ],
        "TRY(-a) must preserve negative sign for inner Dec64 results"
    );

    let got_masked: Vec<ScalarValue> = (0..4).map(|r| out[5].get_scalar(r)).collect();
    assert_eq!(
        got_masked,
        vec![ScalarValue::Decimal128(100, 11, 2); 4],
        "active==0 TRY(-a) branch must keep dec64_bound consistent"
    );
}
