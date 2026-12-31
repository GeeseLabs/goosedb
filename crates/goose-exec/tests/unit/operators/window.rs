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

mod frames;
mod spill;
mod unordered;

use std::collections::BTreeMap;
use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::pool::MorselThreadPool;
use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_exec::test_utils::operators::ordering::comparator;
use goose_exec::test_utils::operators::ordering::concat_batches;
use goose_exec::test_utils::operators::window::*;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::FrameBound as Bound;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_vector::RowVector;
use goose_vector::Vector;

fn rows_multiset(batches: &[RowVector]) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for b in batches {
        for r in 0..b.num_rows {
            let row = (0..b.columns.len())
                .map(|c| format!("{:?}", b.columns[c].get_scalar(r)))
                .collect::<Vec<_>>()
                .join("|");
            *counts.entry(row).or_insert(0) += 1;
        }
    }
    counts
}

#[test]
fn independent_window_keys_use_driver_pool_and_report_errors_in_key_order() {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::lit;

    let pool = MorselThreadPool::new(4);
    let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::new_constant(ScalarValue::Int64(0), 16_384)],
    )
    .unwrap();
    assert_eq!(
        MorselThreadPool::effective_workers(batch.num_rows, 16, 4),
        1
    );
    let expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![
            col("d").add(lit(1_i64)),
            binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
        ],
        order_by: vec![
            SortExpr::new(cast(lit("bad"), DataType::Int64), true, false),
            SortExpr::new(col("d"), true, true),
        ],
        filter: None,
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let keys = WindowKeys::default();
    let err = keys
        .evaluate(
            &expr,
            Some((&pool, 4)),
            |index| {
                assert!(goose_exec::test_utils::pool::current_pipeline_driver().is_some());
                calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                keys.eval_one(&expr, index, &batch)
            },
            |_| Ok(()),
        )
        .unwrap_err();
    assert_eq!(calls.into_inner(), 4);
    assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
}

#[test]
fn bounded_window_keys_evaluate_sequentially_and_admit_incrementally() {
    use goose_ir::ScalarFunc;
    use goose_ir::cast;
    use goose_ir::lit;
    use goose_ir::scalar_fn;

    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let values = vec![ScalarValue::Utf8("abcd".to_owned()); 4_096];
    let batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
    )
    .unwrap();
    let repeat = |n: i64| scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(n)]);
    let len_repeat = |n: i64| scalar_fn(ScalarFunc::Length, vec![repeat(n)]);
    let expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![
            SortExpr::new(len_repeat(383), true, false),
            SortExpr::new(len_repeat(384), true, false),
        ],
        filter: None,
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let mem = MemoryPool::new(8 << 20);
    let mut charge = MemoryReservation::new(Some(mem.clone()), "Window keys");
    let programs = WindowKeys::default();
    let (keys, ordering) = programs
        .evaluate(
            &expr,
            None,
            |index| programs.eval_one(&expr, index, &batch),
            |column| {
                let mut bytes = 0usize;
                column.visit_allocations(&mut |_, b| bytes += b);
                charge.try_grow(bytes)
            },
        )
        .unwrap();
    assert!(keys.is_empty() && ordering.len() == 2);
    assert_eq!(ordering[0].get_scalar(0), ScalarValue::Int32(1532));
    assert_eq!(ordering[1].get_scalar(0), ScalarValue::Int32(1536));
    assert!(
        programs
            .get(&expr)
            .iter()
            .all(|key| key.compiled().unwrap().len() == 1)
    );
    drop(ordering);
    charge.clear();

    // When key 0's output fills the tight pool, key 1 is rejected before key 2 runs.
    let tight = MemoryPool::new(2 << 20);
    let mut tight_charge = MemoryReservation::new(Some(tight.clone()), "Window keys");
    let oom_expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![
            SortExpr::new(repeat(100), true, false),
            SortExpr::new(repeat(101), true, false),
            SortExpr::new(cast(lit("bad"), DataType::Int64), true, false),
        ],
        filter: None,
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let oom_programs = WindowKeys::default();
    let err = oom_programs
        .evaluate(
            &oom_expr,
            None,
            |index| oom_programs.eval_one(&oom_expr, index, &batch),
            |column| {
                let mut bytes = 0usize;
                column.visit_allocations(&mut |_, b| bytes += b);
                tight_charge.try_grow(bytes)
            },
        )
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(oom_programs.get(&oom_expr)[2].compiled().is_none());
    drop(tight_charge);
    assert_eq!(tight.reserved_bytes(), 0);

    // Rank prefilter also admits keys incrementally and abandons prefiltering before key 2
    // runs.
    let prefilter_pool = MemoryPool::new(2 << 20);
    let prefilter_programs = WindowKeys::default();
    let reduced = prefilter_with_keys(
        std::slice::from_ref(&batch),
        (&oom_expr, &prefilter_programs),
        std::slice::from_ref(&oom_expr),
        1,
        WindowFunc::RowNumber,
        1,
        Some(&prefilter_pool),
    )
    .unwrap();
    assert!(reduced.is_none());
    assert!(prefilter_programs.get(&oom_expr)[2].compiled().is_none());
    drop(prefilter_programs);
    assert_eq!(prefilter_pool.reserved_bytes(), 0);
}

#[test]
fn masked_chunks_and_untyped_nulls_include_flattened_storage() {
    let mask = goose_vector::Bitmap::from_bools(&[true, false]);
    let parts: Vec<_> = (0..8)
        .map(|_| {
            Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 2)
                .with_active_rows(Some(&mask))
                .unwrap()
        })
        .collect();
    // Distinct unmasked broadcasts still copy their payloads during concat;
    // masked broadcasts are single-layer FlatVector dictionaries whose backing buffers are
    // shared.
    let unmasked: Vec<_> = (0..8)
        .map(|i| Vector::new_constant(ScalarValue::Utf8(format!("{i}{}", "x".repeat(1 << 20))), 2))
        .collect();
    assert!(concat_workspace_bytes(&unmasked) >= 8 << 20);
    assert!(concat_workspace_bytes(&parts) < 1 << 20);
    assert!(flatten_workspace_bytes(&Vector::new_null(DataType::Null, 262_144)) >= 4 << 20);
}

#[test]
fn flatten_admits_sanitized_codes_and_validity() {
    let base = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)])
        .unwrap()
        .to_flat();
    let clean = Vector::Dictionary(goose_vector::DictionaryVector {
        values: Arc::new(base.clone()),
        indices: goose_vector::AlignedBuffer::new_filled(0, 1024),
        nulls: Some(goose_vector::Bitmap::new_all_set(1024)),
    });
    let oob = Vector::Dictionary(goose_vector::DictionaryVector {
        values: Arc::new(base),
        indices: goose_vector::AlignedBuffer::new_filled(u32::MAX, 1024),
        nulls: Some(goose_vector::Bitmap::new_all_unset(1024)),
    });
    assert!(flatten_workspace_bytes(&oob) >= flatten_workspace_bytes(&clean) + 4096);
}

#[test]
fn compound_window_keys_and_filters_preserve_bounded_error_order() {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::lit;

    let input = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Int64, false),
    ]));
    let batches = [("1", 0), ("bad", 1)].map(|(s, d)| {
        RowVector::new(
            input.clone(),
            vec![
                Vector::new_constant(s.into(), 16_384),
                Vector::new_constant(ScalarValue::Int64(d), 16_384),
            ],
        )
        .unwrap()
    });
    let key = cast(col("s"), DataType::Int64).add(binary(lit(1_i64), BinaryOp::IntDiv, col("d")));
    let exprs = [WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![SortExpr::new(key, true, false)],
        filter: None,
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    let schema = WindowExpr::stage_schema(&exprs, &["rn"], None, &input).unwrap();
    let config = ExecutionConfig {
        num_drivers: 2,
        ..Default::default()
    };
    let error = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::TypeMismatch);
    let bounded_error = execute_batches_with_pool(
        &batches,
        &input,
        &exprs,
        None,
        &schema,
        &config,
        Some(MemoryPool::new(64 << 20)),
    )
    .unwrap_err();
    assert_eq!(bounded_error.code, goose_ir::ErrorCode::TypeMismatch);
    // Single-driver bounded evaluation must preserve whole-batch error precedence
    // (`TypeMismatch`) matching unbounded single-driver evaluation for compound
    // fallible expressions.
    let single_config = ExecutionConfig {
        num_drivers: 1,
        ..Default::default()
    };
    let single_unbounded =
        execute_batches(&batches, &input, &exprs, None, &schema, &single_config).unwrap_err();
    assert_eq!(single_unbounded.code, goose_ir::ErrorCode::TypeMismatch);
    let single_bounded = execute_batches_with_pool(
        &batches,
        &input,
        &exprs,
        None,
        &schema,
        &single_config,
        Some(MemoryPool::new(64 << 20)),
    )
    .unwrap_err();
    assert_eq!(single_bounded.code, goose_ir::ErrorCode::TypeMismatch);

    let count = [WindowExpr {
        func: WindowFunc::Count,
        order_by: vec![],
        filter: Some(Box::new(binary(
            cast(col("s"), DataType::Int64),
            BinaryOp::Gt,
            binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
        ))),
        ..exprs[0].clone()
    }];
    let count_schema = WindowExpr::stage_schema(&count, &["rn"], None, &input).unwrap();
    for cfg in [&single_config, &config] {
        for pool in [None, Some(MemoryPool::new(64 << 20))] {
            let err =
                execute_batches_with_pool(&batches, &input, &count, None, &count_schema, cfg, pool)
                    .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::TypeMismatch);
        }
    }

    // Filtered 2-driver compound expression must also match unbounded filtered evaluation
    // (`TypeMismatch`, not `DivisionByZero` from chunk slicing).
    let filt_input = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Int64, false),
        Field::new("keep", DataType::Boolean, false),
    ]));
    let filt_batches: Vec<RowVector> = batches
        .iter()
        .map(|b| {
            RowVector::new(
                filt_input.clone(),
                vec![
                    b.column(0).clone(),
                    b.column(1).clone(),
                    Vector::new_constant(ScalarValue::Boolean(true), b.num_rows),
                ],
            )
            .unwrap()
        })
        .collect();
    let filt_exprs = [WindowExpr {
        func: WindowFunc::Count,
        args: vec![cast(col("s"), DataType::Int64).add(binary(
            lit(1_i64),
            BinaryOp::IntDiv,
            col("d"),
        ))],
        partition_by: vec![],
        order_by: vec![],
        filter: Some(Box::new(col("keep"))),
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    let filt_schema = WindowExpr::stage_schema(&filt_exprs, &["cnt"], None, &filt_input).unwrap();
    let filt_unbounded = execute_batches(
        &filt_batches,
        &filt_input,
        &filt_exprs,
        None,
        &filt_schema,
        &config,
    )
    .unwrap_err();
    assert_eq!(filt_unbounded.code, goose_ir::ErrorCode::TypeMismatch);
    let filt_bounded = execute_batches_with_pool(
        &filt_batches,
        &filt_input,
        &filt_exprs,
        None,
        &filt_schema,
        &config,
        Some(MemoryPool::new(64 << 20)),
    )
    .unwrap_err();
    assert_eq!(filt_bounded.code, goose_ir::ErrorCode::TypeMismatch);
}

#[test]
fn computed_window_masks_division_before_ordered_sum() {
    use goose_exec::test_utils::expr_eval::eval_expr;
    use goose_exec::test_utils::expr_eval::eval_expr_with_active;
    use goose_exec::test_utils::expr_eval::eval_filter;
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::lit;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let values = [0, 2, 1, 4, 3].map(ScalarValue::Int64);
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let mut output = (*schema).clone();
    output.fields.push(Field::new("s", DataType::Int64, true));
    let expr = WindowExpr {
        func: WindowFunc::Sum,
        args: vec![binary(lit(12_i64), BinaryOp::IntDiv, col("x"))],
        partition_by: vec![binary(col("x"), BinaryOp::Mod, lit(2_i64))],
        order_by: vec![SortExpr::new(
            binary(lit(0_i64), BinaryOp::Sub, col("x")),
            true,
            false,
        )],
        filter: Some(Box::new(binary(col("x"), BinaryOp::NotEq, lit(0_i64)))),
        frame: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let partition = eval_expr(&expr.partition_by[0], &batch).unwrap();
    let order = eval_expr(&expr.order_by[0].expr, &batch).unwrap();
    let selected = eval_filter(expr.filter.as_ref().unwrap(), &batch).unwrap();
    let arg = eval_expr_with_active(&expr.args[0], &batch, Some(&selected)).unwrap();
    let expected = (0..batch.num_rows)
        .map(|i| {
            let sum = selected
                .iter_selected()
                .filter(|&j| {
                    partition.get_scalar(i) == partition.get_scalar(j)
                        && order
                            .get_scalar(j)
                            .partial_cmp(&order.get_scalar(i))
                            .unwrap()
                            .is_le()
                })
                .map(|j| match arg.get_scalar(j) {
                    ScalarValue::Int64(n) => n,
                    _ => unreachable!(),
                })
                .sum::<i64>();
            (values[i].clone(), ScalarValue::Int64(sum))
        })
        .collect::<goose_ir::hash::TableMap<_, _>>();
    let out = execute_batches(
        &[batch],
        &schema,
        &[expr],
        None,
        &output,
        &ExecutionConfig::default(),
    )
    .unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), values.len());
    for b in out {
        for i in 0..b.num_rows {
            assert_eq!(
                b.column(1).get_scalar(i),
                expected[&b.column(0).get_scalar(i)]
            );
        }
    }
}

#[test]
fn bounded_rank_evaluates_only_selected_rows_and_charges_candidates() {
    let txt_field = Field::new("txt", DataType::Utf8, false).with_id(goose_ir::next_column_id());
    let schema = Arc::new(Schema::new(vec![txt_field.clone()]));
    let mut fields = schema.fields.clone();
    fields.push(Field::new("rn", DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let output = Schema::new(fields.into_vec());
    let exprs = [WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![SortExpr::new(
            goose_ir::cast(goose_ir::col_ref(&txt_field), DataType::Int64),
            true,
            false,
        )],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    let batches: Vec<_> = (0..2)
        .map(|i| {
            let values: Vec<_> = (0..4097)
                .map(|j| {
                    ScalarValue::Utf8(if j == 0 {
                        "invalid_int".into()
                    } else {
                        (i * 4096 + j).to_string()
                    })
                })
                .collect();
            let selected: Vec<_> = (0..values.len()).map(|j| j != 0).collect();
            RowVector::new(
                schema.clone(),
                vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
            )
            .unwrap()
            .with_selection(goose_vector::SelectivityVector::from_bitmap(
                goose_vector::Bitmap::from_bools(&selected),
            ))
        })
        .collect();
    let config = ExecutionConfig::default().with_num_drivers(2);
    let out = execute_batches_with_pool(&batches, &schema, &exprs, Some(3), &output, &config, None)
        .unwrap();
    let mut values: Vec<_> = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.column(0).get_scalar(i).to_string()))
        .collect();
    values.sort();
    assert_eq!(values, ["1", "2", "3"]);

    let dense: Vec<_> = batches.iter().map(RowVector::compact).collect();
    let pool = MemoryPool::new(256);
    let error = execute_batches_with_pool(
        &dense,
        &schema,
        &exprs,
        Some(3),
        &output,
        &config,
        Some(pool.clone()),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(error.to_string().contains("WindowExec"));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn streaming_bounded_rank_prefilter_matches_exact_window_with_ties_and_nulls() {
    let p_field = Field::new("p", DataType::Utf8, true).with_id(goose_ir::next_column_id());
    let o_field =
        Field::new("o", DataType::Decimal(18, 2), true).with_id(goose_ir::next_column_id());
    let payload_field =
        Field::new("payload", DataType::Int32, false).with_id(goose_ir::next_column_id());
    let schema = Arc::new(Schema::new(vec![
        p_field.clone(),
        o_field.clone(),
        payload_field.clone(),
    ]));
    let out_schema = Schema::new(vec![
        p_field.clone(),
        o_field.clone(),
        payload_field,
        Field::new("rk", DataType::Int64, false).with_id(goose_ir::next_column_id()),
    ]);

    // Build 6 multi-batch chunks with 4 partitions (including NULL), NULL order keys,
    // and heavy ties right on the K=5 boundary.
    let mut batches = Vec::new();
    let mut payload = 0i32;
    for chunk in 0..6usize {
        let mut ps = Vec::with_capacity(64);
        let mut os = Vec::with_capacity(64);
        let mut vals = Vec::with_capacity(64);
        for i in 0..64usize {
            let p = match (chunk + i) % 4 {
                0 => ScalarValue::Null(DataType::Utf8),
                1 => ScalarValue::Utf8("cat_short".into()),
                2 => ScalarValue::Utf8("cat_long_out_of_line_name".into()),
                _ => ScalarValue::Utf8("cat_other_long_name_xyz".into()),
            };
            // Values include NULL and repeated ties at 100, 90, 80, etc.
            let o = if (chunk * 7 + i) % 13 == 0 {
                ScalarValue::Null(DataType::Decimal(18, 2))
            } else {
                let bucket = ((chunk * 17 + i * 3) % 11) as i128 * 10;
                ScalarValue::Decimal128(bucket, 18, 2)
            };
            ps.push(p);
            os.push(o);
            vals.push(ScalarValue::Int32(payload));
            payload += 1;
        }
        batches.push(
            RowVector::new(
                schema.clone(),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &ps).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(18, 2), &os).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &vals).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let single_batch = vec![concat_batches(schema.clone(), &batches, 1).unwrap()];
    let cfg = ExecutionConfig::default().with_num_drivers(4);

    for (func, asc, nulls_first, with_part) in [
        (WindowFunc::DenseRank, false, false, true),
        (WindowFunc::Rank, false, false, true),
        (WindowFunc::Rank, false, true, true),
        (WindowFunc::Rank, true, true, true),
        (WindowFunc::Rank, true, false, false),
        (WindowFunc::RowNumber, false, false, true),
        (WindowFunc::RowNumber, true, false, false),
    ] {
        let win = WindowExpr {
            func,
            args: vec![],
            partition_by: if with_part {
                vec![goose_ir::col_ref(&p_field), goose_ir::lit(1i64)]
            } else {
                vec![]
            },
            order_by: vec![
                SortExpr::new(goose_ir::col_ref(&o_field), asc, nulls_first),
                SortExpr::new(goose_ir::col_ref(&p_field), !asc, !nulls_first),
            ],
            frame: None,
            data_type: DataType::Int64,
            filter: None,
            ignore_nulls: false,
        };
        let exprs = [win];
        let k = 5;

        // Reference: single batch bypasses streaming prefilter.
        let expected =
            execute_batches(&single_batch, &schema, &exprs, Some(k), &out_schema, &cfg).unwrap();

        // Prefilter directly, verify reduction, then evaluate exact window.
        let prefiltered =
            streaming_bounded_rank_prefilter(&batches, &exprs[0], &exprs, k, func, 4, None)
                .unwrap()
                .expect("prefilter should trigger on multi-batch decimal rank/row_number");
        let pre_rows: usize = prefiltered.iter().map(|b| b.num_rows).sum();
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert!(
            pre_rows < total_rows,
            "prefilter should discard outranked rows"
        );

        let actual =
            execute_batches(&prefiltered, &schema, &exprs, Some(k), &out_schema, &cfg).unwrap();

        if func != WindowFunc::RowNumber {
            assert_eq!(rows_multiset(&actual), rows_multiset(&expected));
        } else {
            // For ROW_NUMBER with ties, exact payload tie-breaking across drivers can pick any
            // tied peer, so compare (partition, order_key, rank) multisets and total row
            // counts.
            let proj_keys = |bs: &[RowVector]| -> BTreeMap<String, usize> {
                let mut m = BTreeMap::new();
                for b in bs {
                    for r in 0..b.num_rows {
                        let k = format!(
                            "{:?}|{:?}|{:?}",
                            b.columns[0].get_scalar(r),
                            b.columns[1].get_scalar(r),
                            b.columns[3].get_scalar(r),
                        );
                        *m.entry(k).or_insert(0) += 1;
                    }
                }
                m
            };
            assert_eq!(proj_keys(&actual), proj_keys(&expected));
        }
    }
}

#[test]
fn window_partition_groups_handles_single_int_nulls_and_multi_key_without_global_hashes() {
    let int_col = Vector::from_scalars(
        &DataType::Int32,
        &[
            ScalarValue::Int32(-5),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Int32(42),
            ScalarValue::Int32(-5),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Int32(0),
            ScalarValue::Int32(42),
        ],
    )
    .unwrap()
    .to_flat();
    let rows: Vec<u32> = (0..7).collect();
    let (grouped, offsets) = keys::groups(rows.clone(), &[], std::slice::from_ref(&int_col));
    let mut spans: Vec<Vec<u32>> = offsets
        .windows(2)
        .map(|w| {
            let mut s = grouped[w[0]..w[1]].to_vec();
            s.sort_unstable();
            s
        })
        .collect();
    spans.sort();
    assert_eq!(spans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

    // Multi-key fallback (Int32 + Utf8) with NULLs and duplicates.
    let str_col = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("b".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("b".into()),
            ScalarValue::Utf8("c".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap()
    .to_flat();
    let (mg, moff) = keys::groups(rows, &[], &[int_col, str_col]);
    let mut mspans: Vec<Vec<u32>> = moff
        .windows(2)
        .map(|w| {
            let mut s = mg[w[0]..w[1]].to_vec();
            s.sort_unstable();
            s
        })
        .collect();
    mspans.sort();
    assert_eq!(mspans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

    // Fixed-width Float64 canonicalization (-0.0 == +0.0, NaN == NaN, distinct from NULL).
    let f64_col = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Null(DataType::Float64),
        ],
    )
    .unwrap()
    .to_flat();
    let (fg, foff) = keys::groups((0..6).collect(), &[], std::slice::from_ref(&f64_col));
    let mut fspans: Vec<Vec<u32>> = foff
        .windows(2)
        .map(|w| {
            let mut s = fg[w[0]..w[1]].to_vec();
            s.sort_unstable();
            s
        })
        .collect();
    fspans.sort();
    assert_eq!(fspans, vec![vec![0, 1], vec![2, 3], vec![4, 5]]);

    // Multi-key nullable Int64 + Int64 (130 bits -> U192 packed table) with subset `rows`.
    let i64_a = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(0),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(0),
        ],
    )
    .unwrap()
    .to_flat();
    let i64_b = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(0),
            ScalarValue::Int64(0),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(0),
        ],
    )
    .unwrap()
    .to_flat();
    let (ug, uoff) = keys::groups(vec![0, 1, 2, 3, 4, 5], &[], &[i64_a, i64_b]);
    let mut uspans: Vec<Vec<u32>> = uoff
        .windows(2)
        .map(|w| {
            let mut s = ug[w[0]..w[1]].to_vec();
            s.sort_unstable();
            s
        })
        .collect();
    uspans.sort();
    assert_eq!(uspans, vec![vec![0, 3], vec![1], vec![2, 5], vec![4]]);

    // Single Int64 extreme values (i64::MIN, i64::MAX, -1, 0) + NULLs + tied ORDER BY
    // across ROWS frame, RANGE frame, and RANK() peer grouping via full WindowExec.
    use goose_ir::WindowFrame;
    let win_schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("o", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let p_vals = vec![
        ScalarValue::Int64(i64::MIN),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::Int64(i64::MAX),
        ScalarValue::Int64(i64::MAX),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(-1),
        ScalarValue::Int64(0),
    ];
    // Include duplicate order keys (10, 10) and NULL order keys to test peer grouping.
    let o_vals = vec![
        ScalarValue::Int64(10),
        ScalarValue::Int64(10),
        ScalarValue::Int64(20),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(5),
        ScalarValue::Int64(1),
        ScalarValue::Int64(1),
        ScalarValue::Int64(2),
        ScalarValue::Int64(7),
        ScalarValue::Int64(7),
    ];
    let v_vals = vec![
        ScalarValue::Int64(1),
        ScalarValue::Int64(2),
        ScalarValue::Int64(4),
        ScalarValue::Int64(10),
        ScalarValue::Int64(20),
        ScalarValue::Int64(100),
        ScalarValue::Int64(200),
        ScalarValue::Int64(400),
        ScalarValue::Int64(9),
        ScalarValue::Int64(8),
    ];
    let batch = RowVector::new(
        Arc::clone(&win_schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &p_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &o_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &v_vals).unwrap(),
        ],
    )
    .unwrap();
    let make_win = |func: WindowFunc, args: Vec<Expr>, frame: Option<WindowFrame>| WindowExpr {
        func,
        args,
        partition_by: vec![col("p")],
        order_by: vec![SortExpr::new(col("o"), true, true)],
        frame,
        data_type: DataType::Int64,
        filter: None,
        ignore_nulls: false,
    };
    let exprs = vec![
        make_win(WindowFunc::Rank, vec![], None),
        make_win(WindowFunc::DenseRank, vec![], None),
        make_win(
            WindowFunc::Sum,
            vec![col("v")],
            Some(WindowFrame::Range {
                start: Bound::UnboundedPreceding,
                end: Bound::CurrentRow,
            }),
        ),
        make_win(
            WindowFunc::Sum,
            vec![col("v")],
            Some(WindowFrame::Rows {
                start: Bound::UnboundedPreceding,
                end: Bound::CurrentRow,
            }),
        ),
    ];
    let out_schema = Arc::new(
        WindowExpr::stage_schema(
            &exprs,
            &["rk", "drk", "range_sum", "rows_sum"],
            None,
            &win_schema,
        )
        .unwrap(),
    );
    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let out = execute_batches(&[batch], &win_schema, &exprs, None, &out_schema, &cfg).unwrap();
    type WinRow = (Option<i64>, Option<i64>, i64, i64, i64, i64, i64);
    let mut got: Vec<WinRow> = Vec::new();
    for b in &out {
        let b = b.compact();
        for r in 0..b.num_rows {
            let opt_i64 = |col_idx: usize| match b.columns[col_idx].get_scalar(r) {
                ScalarValue::Int64(x) => Some(x),
                ScalarValue::Null(_) => None,
                other => panic!("unexpected scalar {other:?}"),
            };
            got.push((
                opt_i64(0),
                opt_i64(1),
                opt_i64(2).unwrap(),
                opt_i64(3).unwrap(),
                opt_i64(4).unwrap(),
                opt_i64(5).unwrap(),
                opt_i64(6).unwrap(),
            ));
        }
    }
    got.sort();
    // Verify exact partition isolation (i64::MIN, i64::MAX, NULL, -1, 0), tied RANK/DENSE_RANK
    // (1, 1, 3 / 1, 1, 2), RANGE sum including all tied peers (1+2=3, 100+200=300), and ROWS
    // running sum respecting peer tie order.
    let mut expected = vec![
        // NULL partition: o=1 (v=100,200 tied peers -> rk=1, drk=1, range=300), o=2 (v=400 ->
        // rk=3, drk=2, range=700)
        (None, Some(1), 100, 1, 1, 300, 100),
        (None, Some(1), 200, 1, 1, 300, 300),
        (None, Some(2), 400, 3, 2, 700, 700),
        // i64::MIN partition: o=10 (v=1,2 tied -> rk=1, drk=1, range=3), o=20 (v=4 -> rk=3,
        // drk=2, range=7)
        (Some(i64::MIN), Some(10), 1, 1, 1, 3, 1),
        (Some(i64::MIN), Some(10), 2, 1, 1, 3, 3),
        (Some(i64::MIN), Some(20), 4, 3, 2, 7, 7),
        // -1 and 0 partitions isolated
        (Some(-1), Some(7), 9, 1, 1, 9, 9),
        (Some(0), Some(7), 8, 1, 1, 8, 8),
        // i64::MAX partition: NULLS FIRST -> o=NULL (v=10), o=5 (v=20)
        (Some(i64::MAX), None, 10, 1, 1, 10, 10),
        (Some(i64::MAX), Some(5), 20, 2, 2, 30, 30),
    ];
    expected.sort();
    // Note: ROWS running sum within equal-order peers may visit (100,200) or (200,100)
    // depending on sort tie order, so check exact (p, o, rk, drk, range_sum) and verify
    // ROWS sum per partition matches prefix sums of visited peer values.
    let proj = |rows: &[WinRow]| {
        let mut v: Vec<_> = rows
            .iter()
            .map(|&(p, o, val, rk, drk, rsum, _)| (p, o, val, rk, drk, rsum))
            .collect();
        v.sort();
        v
    };
    assert_eq!(proj(&got), proj(&expected));
    // For distinct-order rows, ROWS sum must equal exact RANGE sum.
    for &(p, o, _, _, _, rsum, rows_sum) in &got {
        if matches!(o, None | Some(2 | 5 | 7 | 20)) {
            assert_eq!(rows_sum, rsum, "mismatch for p={p:?} o={o:?}");
        }
    }
}

#[test]
fn packed_order_key_matches_canonical_comparator_across_types_and_directions() {
    use goose_ir::SortExpr;

    let f64_vals = [
        f64::NEG_INFINITY,
        -1e100,
        -1.0,
        -0.0,
        0.0,
        1.0,
        1e100,
        f64::INFINITY,
        f64::from_bits(0xfff8_0000_0000_0001),
        f64::from_bits(0x7ff8_0000_0000_0002),
    ];
    let f64_flat = Vector::from_scalars(
        &DataType::Float64,
        &f64_vals
            .iter()
            .map(|&v| ScalarValue::Float64(v))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();
    let i64_vals = [i64::MIN, -100, -1, 0, 1, 100, i64::MAX];
    let i64_flat = Vector::from_scalars(
        &DataType::Int64,
        &i64_vals
            .iter()
            .map(|&v| ScalarValue::Int64(v))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();
    let u64_vals = [0u64, 1, 1u64 << 63, u64::MAX];
    let u64_flat = Vector::from_scalars(
        &DataType::UInt64,
        &u64_vals
            .iter()
            .map(|&v| ScalarValue::UInt64(v))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();

    for (flat, len) in [
        (&f64_flat, f64_vals.len()),
        (&i64_flat, i64_vals.len()),
        (&u64_flat, u64_vals.len()),
    ] {
        for asc in [true, false] {
            let spec = SortExpr {
                expr: goose_ir::col("x"),
                asc,
                nulls_first: false,
            };
            let cmp = comparator(std::slice::from_ref(flat), &[spec]);
            let packed = PackedCol::from_flat(flat, asc).unwrap();
            for a in 0..len {
                for b in 0..len {
                    assert_eq!(
                        packed.key(a).cmp(&packed.key(b)),
                        cmp(a, b),
                        "order mismatch asc={asc} a={a} b={b}"
                    );
                }
            }
        }
    }
}

#[test]
fn skewed_giant_partition_window_matches_single_threaded_reference() {
    use goose_ir::Field;
    use goose_ir::SortExpr;

    // 20,000 rows where partition 0 carries 12,000 rows (> 50%, triggering heavy-shard
    // intra-shard parallelism and packed 2-key sorting).
    let n = 20_000usize;
    let mut p_vals = Vec::with_capacity(n);
    let mut o1_vals = Vec::with_capacity(n);
    let mut o2_vals = Vec::with_capacity(n);
    let mut amt_vals = Vec::with_capacity(n);
    for i in 0..n {
        let p = if i < 12_000 {
            0
        } else {
            ((i - 12_000) % 63 + 1) as i64
        };
        // Deterministic scrambled timestamps with deliberate ties on o1.
        let o1 = ((i.wrapping_mul(2654435761) >> 16) % 500) as i64;
        let o2 = (n - i) as i64;
        let amt = ((i % 97) as f64) * 1.25 - 40.0;
        p_vals.push(ScalarValue::Int64(p));
        o1_vals.push(ScalarValue::Int64(o1));
        o2_vals.push(ScalarValue::Int64(o2));
        amt_vals.push(ScalarValue::Float64(amt));
    }
    let input_schema = Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("o1", DataType::Int64, false),
        Field::new("o2", DataType::Int64, false),
        Field::new("amt", DataType::Float64, false),
    ]);
    let batch = RowVector::new(
        Arc::new(input_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &p_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &o1_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &o2_vals).unwrap(),
            Vector::from_scalars(&DataType::Float64, &amt_vals).unwrap(),
        ],
    )
    .unwrap();
    let part = vec![goose_ir::col("p")];
    let ord = vec![
        SortExpr {
            expr: goose_ir::col("o1"),
            asc: true,
            nulls_first: false,
        },
        SortExpr {
            expr: goose_ir::col("o2"),
            asc: false,
            nulls_first: false,
        },
    ];
    let exprs = vec![
        WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: part.clone(),
            order_by: ord.clone(),
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        },
        WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: part.clone(),
            order_by: ord.clone(),
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        },
        WindowExpr {
            func: WindowFunc::Sum,
            args: vec![goose_ir::col("amt")],
            partition_by: part,
            order_by: ord,
            frame: Some(goose_ir::WindowFrame::Rows {
                start: Bound::UnboundedPreceding,
                end: Bound::CurrentRow,
            }),
            filter: None,
            data_type: DataType::Float64,
            ignore_nulls: false,
        },
    ];
    let mut out_fields = input_schema.fields.clone();
    out_fields.push(Field::new("rn", DataType::Int64, false));
    out_fields.push(Field::new("rk", DataType::Int64, false));
    out_fields.push(Field::new("rsum", DataType::Float64, true));
    let out_schema = Schema::new(out_fields.into_vec());

    let cfg1 = ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    };
    let cfg4 = ExecutionConfig {
        num_drivers: 4,
        ..ExecutionConfig::default()
    };

    let collect_rows = |batches: Vec<RowVector>| {
        let mut rows = Vec::with_capacity(n);
        for b in batches {
            for r in 0..b.num_rows {
                let ScalarValue::Int64(p) = b.columns[0].get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Int64(o1) = b.columns[1].get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Int64(o2) = b.columns[2].get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Int64(rn) = b.columns[4].get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Int64(rk) = b.columns[5].get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Float64(rsum) = b.columns[6].get_scalar(r) else {
                    unreachable!()
                };
                rows.push((p, o1, o2, rn, rk, rsum.to_bits()));
            }
        }
        rows.sort_unstable();
        rows
    };

    let ref_rows = collect_rows(
        execute_batches_with_pool(
            std::slice::from_ref(&batch),
            &input_schema,
            &exprs,
            None,
            &out_schema,
            &cfg1,
            None,
        )
        .unwrap(),
    );
    let par_rows = collect_rows(
        execute_batches_with_pool(
            std::slice::from_ref(&batch),
            &input_schema,
            &exprs,
            None,
            &out_schema,
            &cfg4,
            None,
        )
        .unwrap(),
    );
    assert_eq!(ref_rows.len(), n);
    assert_eq!(par_rows, ref_rows);
}

#[test]
fn bounded_window_checks_cancellation_before_retrying_values_and_filters() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering::Relaxed;

    use goose_ir::ScalarFunc;
    use goose_ir::lit;
    use goose_ir::scalar_fn;

    let input = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let data = vec![ScalarValue::Utf8("x".into()); 256];
    let batch = RowVector::new(
        input.clone(),
        vec![Vector::from_scalars(&DataType::Utf8, &data).unwrap()],
    )
    .unwrap();
    let repeat = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65536_i64)]);
    for filter in [false, true] {
        let exprs = [WindowExpr {
            func: WindowFunc::Count,
            args: if filter { vec![] } else { vec![repeat.clone()] },
            filter: filter.then(|| Box::new(goose_ir::is_not_null(repeat.clone()))),
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }];
        let schema = WindowExpr::stage_schema(&exprs, &["cnt"], None, &input).unwrap();
        let pool = MemoryPool::new(8 << 20);
        let cancelled = AtomicBool::new(false);
        let err = execute_batches_with_cancel(
            std::slice::from_ref(&batch),
            WindowBatchSpec {
                input: &input,
                exprs: &exprs,
                limit: None,
                schema: &schema,
                config: &ExecutionConfig::default(),
                memory_pool: Some(pool.clone()),
            },
            &|| {
                if pool.peak_bytes() > 4 << 20 {
                    cancelled.store(true, Relaxed);
                }
                if cancelled.load(Relaxed) {
                    exn::bail!(ExecError::cancelled("cancelled during evaluation"));
                }
                Ok(())
            },
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn bounded_window_charges_each_chunk_incrementally_before_concat() {
    use goose_ir::ScalarFunc;
    use goose_ir::lit;
    use goose_ir::scalar_fn;

    let n = 65_536usize;
    let dict_vals: Vec<_> = (0..128_u32)
        .map(|i| ScalarValue::Utf8(format!("{i:04}{}", "x".repeat(124))))
        .collect();
    let dict_vec = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &dict_vals)
            .unwrap()
            .to_flat(),
    );
    let codes: Vec<u32> = (0..n).map(|i| (i % 128) as u32).collect();
    let s_col = Vector::Dictionary(goose_vector::DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&codes),
        values: dict_vec,
        nulls: None,
    });
    let input_schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let batch = RowVector::new(Arc::new(input_schema.clone()), vec![s_col]).unwrap();
    let exprs = vec![WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    let out_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let cfg = ExecutionConfig {
        num_drivers: 4,
        ..ExecutionConfig::default()
    };
    let pool = MemoryPool::new(32 << 20);
    let err = execute_batches_with_pool(
        std::slice::from_ref(&batch),
        &input_schema,
        &exprs,
        None,
        &out_schema,
        &cfg,
        Some(pool.clone()),
    )
    .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(pool.peak_bytes() <= 32 << 20);
    assert_eq!(pool.reserved_bytes(), 0);
}

// Constant 4 KiB string over 65,536 rows flattens with shared payload (~1 MiB, not 257 MiB)
// and therefore succeeds cleanly under a 32 MiB bounded pool.
#[test]
fn bounded_window_shares_a_constant_payload_across_rows() {
    let input_schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let out_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let constant = Vector::new_constant(ScalarValue::Utf8("k".repeat(4096)), 65_536);
    let batch = RowVector::new(Arc::new(input_schema.clone()), vec![constant]).unwrap();
    let exprs = [WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![col("s")],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    assert_bounded_window(&batch, &input_schema, &exprs, &out_schema, 32 << 20);
}

/// 32,768 rows over 16,385 entries: half the rows repeat one 512-byte value and the rest are
/// distinct, so more than half of the dictionary entries are referenced.
fn wide_dictionary() -> Vector {
    let mut values = Vec::with_capacity(16_385);
    values.push(ScalarValue::Utf8("z".repeat(512)));
    values.extend((1..16_385_u32).map(|i| ScalarValue::Utf8(format!("{i:04}"))));
    let mut codes = vec![0_u32; 16_384];
    codes.extend(1_u32..16_385);
    Vector::Dictionary(goose_vector::DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&codes),
        values: Arc::new(
            Vector::from_scalars(&DataType::Utf8, &values)
                .unwrap()
                .to_flat(),
        ),
        nulls: None,
    })
}

fn length_of_repeated_input(count: Expr) -> Expr {
    use goose_ir::ScalarFunc;
    use goose_ir::scalar_fn;

    scalar_fn(
        ScalarFunc::Length,
        vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), count])],
    )
}

// Bounded Window chunks compact referenced dictionaries and preserve dictionary evaluation
// for `LENGTH(REPEAT(s, 1024))` on 32,768 rows (> 50% density) without 8 GiB amplification.
#[test]
fn bounded_window_compacts_referenced_dictionary_values() {
    let input_schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let out_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("rn", DataType::Int64, false),
    ]);
    let batch = RowVector::new(Arc::new(input_schema.clone()), vec![wide_dictionary()]).unwrap();
    let exprs = [WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![length_of_repeated_input(goose_ir::lit(1024_i64))],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    assert_bounded_window(&batch, &input_schema, &exprs, &out_schema, 32 << 20);
}

fn assert_filtered_argument_fits(keep: impl Fn(usize) -> bool) {
    let schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("keep", DataType::Boolean, false),
    ]);
    let out_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("keep", DataType::Boolean, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let keep: Vec<_> = (0..32_768).map(|i| ScalarValue::Boolean(keep(i))).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            wide_dictionary(),
            Vector::from_scalars(&DataType::Boolean, &keep).unwrap(),
        ],
    )
    .unwrap();
    let exprs = [WindowExpr {
        func: WindowFunc::Count,
        args: vec![length_of_repeated_input(goose_ir::lit(1024_i64))],
        partition_by: vec![],
        order_by: vec![],
        frame: None,
        filter: Some(Box::new(col("keep"))),
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    assert_bounded_window(&batch, &schema, &exprs, &out_schema, 16 << 20);
}

// Filtered window argument (`FILTER (WHERE keep)`) compacts dictionary against the
// effective selection so 16,384 repeated rows collapse to 1 active code instead of 8 GiB.
#[test]
fn bounded_window_filter_compacts_to_selected_dictionary_values() {
    assert_filtered_argument_fits(|row| row < 16_384);
}

// With all 32,768 rows selected the argument is adaptively sliced inside 16 MiB without
// materializing the 70 MiB whole-batch intermediate.
#[test]
fn bounded_window_slices_a_fully_selected_filtered_argument() {
    assert_filtered_argument_fits(|_| true);
}

// Bounded Window FILTER (WHERE LENGTH(REPEAT(s, n)) > 0) meters live in the kernel
// and slices 8,192 4-byte rows * 65536 (2 GiB raw) strictly inside an 8 MiB pool.
#[test]
fn bounded_window_meters_a_filter_that_expands_every_row() {
    let schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let out_schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let values: Vec<_> = (0..8192_u32)
        .map(|i| ScalarValue::Utf8(format!("{i:04}")))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(65_536); 8192])
                .unwrap(),
        ],
    )
    .unwrap();
    let exprs = [WindowExpr {
        func: WindowFunc::Count,
        args: vec![],
        partition_by: vec![],
        order_by: vec![],
        frame: None,
        filter: Some(Box::new(
            length_of_repeated_input(col("n")).gt(goose_ir::lit(0_i32)),
        )),
        data_type: DataType::Int64,
        ignore_nulls: false,
    }];
    let out = assert_bounded_window(&batch, &schema, &exprs, &out_schema, 8 << 20);
    assert_eq!(out[0].column(2).get_scalar(0), ScalarValue::Int64(8192));
}

/// Runs four drivers under a pool of `limit` bytes and checks that every row returns, the
/// peak stays within the limit and no reservation leaks.
fn assert_bounded_window(
    batch: &RowVector,
    input_schema: &Schema,
    exprs: &[WindowExpr],
    out_schema: &Schema,
    limit: usize,
) -> Vec<RowVector> {
    let cfg = ExecutionConfig {
        num_drivers: 4,
        ..ExecutionConfig::default()
    };
    let pool = MemoryPool::new(limit);
    let out = execute_batches_with_pool(
        std::slice::from_ref(batch),
        input_schema,
        exprs,
        None,
        out_schema,
        &cfg,
        Some(pool.clone()),
    )
    .unwrap();
    let rows: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(rows, batch.num_rows);
    assert!(pool.peak_bytes() <= limit);
    assert_eq!(pool.reserved_bytes(), 0);
    out
}
