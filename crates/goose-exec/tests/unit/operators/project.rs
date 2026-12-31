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

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::project::*;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Bitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn name_bound_projections_keep_their_input_slot() {
    let x = |q| Field::new("x", DataType::Int64, false).with_qualifier(q);
    let duplicate = |name| Field::new(name, DataType::Int64, false).with_id(goose_ir::ColumnId(7));
    let output = Arc::new(Schema::from_fields(
        ["raw", "next"].map(|name| Field::new(name, DataType::Int64, false)),
    ));
    for (input, runtime, expr, reusable) in [
        (
            [x("l"), x("r")],
            [x("r"), x("l")],
            goose_ir::col_typed(Some("l".into()), "x", DataType::Int64),
            false,
        ),
        (
            [duplicate("a"), duplicate("b")],
            [duplicate("a"), duplicate("b")],
            goose_ir::col_typed(None, "b", DataType::Int64),
            true,
        ),
        (
            ["a", "b"].map(|n| Field::new(n, DataType::Int64, false).with_qualifier("t")),
            ["a", "b"].map(|n| Field::new(n, DataType::Int64, false)),
            goose_ir::col_typed(None, "b", DataType::Int64),
            true,
        ),
    ] {
        let schema = Schema::from_fields(input);
        let runtime = Arc::new(Schema::from_fields(runtime));
        let next = expr.clone() + lit(1i64);
        let dictionary = Vector::from_dictionary(
            goose_vector::AlignedBuffer::from_slice(&[0]),
            Vector::from_scalars(&DataType::Int64, &[41_i64.into()]).unwrap(),
            None,
        )
        .unwrap();
        for (column, first, expected) in [
            (Vector::new_constant(41i64.into(), 1), expr, 41),
            (dictionary, next.clone(), 42),
        ] {
            let batch = RowVector::new(
                runtime.clone(),
                vec![Vector::new_constant(5i64.into(), 1), column],
            )
            .unwrap();
            let op = ProjectOp::new_compiled(
                vec![first, next.clone()],
                &schema,
                output.clone(),
                OperatorMetrics::new_arc(),
            );
            for enabled in ["0", "1"] {
                let _guard = goose_ir::GlobalContext::isolated()
                    .env("GOOSE_EXEC_PRIMITIVES", enabled)
                    .build()
                    .enter();
                assert_eq!(
                    eval_lane_outputs(&op, &batch)
                        .transpose()
                        .unwrap()
                        .is_some(),
                    reusable && enabled == "1" && expected == 41
                );
                let out = op.process(batch.clone()).unwrap();
                assert_eq!(
                    out.get_row(0),
                    [ScalarValue::Int64(expected), ScalarValue::Int64(42)]
                );
            }
        }
    }
}

#[test]
fn shared_decimal_widening_keeps_selection_and_division_compacts() {
    let decimal = DataType::Decimal(8, 2);
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", decimal.clone(), false),
        Field::new("n", DataType::Int64, false),
    ]));
    let values = Vector::from_scalars(&DataType::Int64, &[0i64.into(), 2i64.into()]).unwrap();
    let batch = RowVector::new(schema.clone(), vec![values.clone(), values])
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true,
        ])));
    for mixed in [false, true] {
        let mut exprs = vec![col("d"), col("d")];
        let mut fields = vec![
            Field::new("a", decimal.clone(), false),
            Field::new("b", decimal.clone(), false),
        ];
        if mixed {
            exprs.push(col("n") + lit(1i64));
            fields.push(schema.field(1).clone());
        }
        let op = ProjectOp::new_compiled(
            exprs,
            &schema,
            Arc::new(Schema::new(fields)),
            OperatorMetrics::new_arc(),
        );
        if !mixed {
            assert_eq!(op.compiled.get().unwrap().as_ref().unwrap().node_count(), 1);
        }
        let out = op.process(batch.clone()).unwrap();
        assert_eq!(out.selection, batch.selection);
        assert_eq!(
            out.column(0).storage_identity(),
            out.column(1).storage_identity()
        );
        assert_eq!(
            out.column(0).get_scalar(1),
            ScalarValue::Decimal128(2, 8, 2)
        );
        if mixed {
            assert_eq!(out.column(2).get_scalar(1), ScalarValue::Int64(3));
        }
    }

    let op = ProjectOp::new_compiled(
        vec![binary(lit(8i64), BinaryOp::IntDiv, col("n"))],
        &schema,
        Arc::new(Schema::new(vec![schema.field(1).clone()])),
        OperatorMetrics::new_arc(),
    );
    assert!(!op.compiled.get().unwrap().as_ref().unwrap().is_infallible());
    let out = op.process(batch.clone()).unwrap();
    assert_eq!(out.selection, batch.selection);
    assert_eq!(out.num_rows, 2);
    assert_eq!(out.active_rows(), 1);
    assert_eq!(out.column(0).get_scalar(1), ScalarValue::Int64(4));

    // Empty and fully deselected batches defer invalid expression errors cleanly.
    let out_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let invalid = ProjectOp::new_compiled(
        vec![col("missing")],
        &schema,
        Arc::clone(&out_schema),
        OperatorMetrics::new_arc(),
    );
    assert!(invalid.compiled.get().unwrap().is_none());
    let empty_out = invalid.process(RowVector::empty(schema.clone())).unwrap();
    assert_eq!(empty_out.num_rows, 0);
    assert_eq!(empty_out.schema, out_schema);
    let zero_active = RowVector::new(
        schema.clone(),
        vec![
            Vector::new_constant(1i64.into(), 2),
            Vector::new_constant(2i64.into(), 2),
        ],
    )
    .unwrap()
    .with_selection(SelectivityVector::empty(2));
    let empty_selected = invalid.process(zero_active).unwrap();
    assert_eq!(empty_selected.num_rows, 0);
    assert_eq!(empty_selected.schema, out_schema);
}

#[test]
fn arithmetic_admits_the_data_slab_before_dense_or_dictionary_evaluation() {
    let n = 4097;
    let schema = Arc::new(Schema::from_fields(
        ["x", "y"].map(|name| Field::new(name, DataType::Int64, false)),
    ));
    let values = (0..n)
        .map(|i| ScalarValue::Int64(i as i64))
        .collect::<Vec<_>>();
    let flat = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let dict = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_fn(2 * n, |i| (i % n) as u32),
        flat.clone(),
        None,
    )
    .unwrap();
    let data = MutableBuffer::<i64>::allocation_bytes_for_capacity(n);
    for (column, rhs) in [(flat, col("y")), (dict, lit(1_i64))] {
        let batch = RowVector::new(schema.clone(), vec![column.clone(), column]).unwrap();
        let project = ProjectOp::new_compiled(
            vec![col("x") + rhs],
            &schema,
            Arc::new(Schema::from_fields([Field::new(
                "sum",
                DataType::Int64,
                false,
            )])),
            OperatorMetrics::new_arc(),
        );
        let compiled = project.compiled.get().unwrap().as_ref().unwrap();
        let pool = goose_exec::MemoryPool::new(data - 1);
        let scope = goose_vector::eval_memory::EvalMemoryScope::enter(pool.clone());
        let result = compiled.eval(&batch);
        assert!(result.is_err_and(|e| e.code == goose_ir::ErrorCode::MemoryLimitExceeded));
        // Refuse the slab in one request, before the kernel writes any output.
        assert!(
            pool.peak_bytes() < n * size_of::<i64>(),
            "peak={}",
            pool.peak_bytes()
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(scope);
    }
}

#[test]
fn dense_arithmetic_preserves_output_types_and_fits_the_lane_budget() {
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Arc::new(Schema::from_fields([Field::new(
        "x",
        DataType::Int64,
        false,
    )]));
    for n in [4095usize, 4096, 4097] {
        let values = (0..n)
            .map(|row| ScalarValue::Int64(row as i64))
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        // The literal needs no buffer. Only x + 1 needs data and validity.
        let bytes = MutableBuffer::<i64>::allocation_bytes_for_capacity(n)
            + MutableBuffer::<u64>::allocation_bytes_for_capacity(n.div_ceil(64));
        for ty in [DataType::Int64, DataType::Utf8] {
            let output = Schema::from_fields([
                Field::new("next", DataType::Int64, false),
                Field::nullable("empty", ty.clone()),
            ]);
            let op = ProjectOp::new_compiled(
                vec![
                    col("x") + lit(1i64),
                    lit(ScalarValue::Null(DataType::Int64)),
                ],
                &schema,
                Arc::new(output),
                OperatorMetrics::new_arc(),
            );
            // At 4,096 rows both paths need the entire data and validity budget.
            // For other sizes the kernel may release unused validity storage.
            for limit in (n == 4096)
                .then_some(bytes - 1)
                .into_iter()
                .chain([bytes, bytes * 2])
            {
                let pool = goose_exec::MemoryPool::new(limit);
                let scope = goose_vector::eval_memory::EvalMemoryScope::enter(pool.clone());
                let result = op.process(batch.clone());
                if limit < bytes {
                    assert_eq!(
                        result.unwrap_err().code,
                        goose_ir::ErrorCode::MemoryLimitExceeded
                    );
                    assert_eq!(pool.reserved_bytes(), 0);
                } else {
                    let out = result.unwrap();
                    assert_eq!(
                        out.column(0).get_scalar(n - 1),
                        ScalarValue::Int64(n as i64)
                    );
                    assert_eq!(out.column(1).get_scalar(0), ScalarValue::Null(ty.clone()));
                }
                drop(scope);
                assert_eq!(pool.reserved_bytes(), 0);
            }
        }
    }
}

#[test]
fn dense_integer_projection_keeps_shared_temporaries_in_registers() {
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Arc::new(Schema::from_fields([Field::new(
        "x",
        DataType::Int64,
        false,
    )]));
    let n = 4096usize;
    let values = (0..n)
        .map(|row| ScalarValue::Int64(row as i64))
        .collect::<Vec<_>>();
    let input = RowVector::new(
        schema.clone(),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let selected = input
        .clone()
        .with_selection(SelectivityVector::from_sorted_u32_indices(n, &[0, 64]));
    let s = col("x") + lit(1i64);
    let twice = s.clone() * lit(2i64);
    // An alias of the first output must reuse its buffer.
    for (exprs, prefer_columns, alias, expected) in [
        (vec![twice.clone()], true, None, vec![130]),
        (
            vec![twice.clone(), twice.clone()],
            true,
            Some(1),
            vec![130, 130],
        ),
        (
            vec![s.clone(), twice.clone(), s.clone()],
            true,
            Some(2),
            vec![65, 130, 65],
        ),
        (
            vec![twice.clone(), twice, s.clone() + lit(3i64)],
            false,
            Some(1),
            vec![130, 130, 68],
        ),
        (vec![s.clone() * s], false, None, vec![4225]),
    ] {
        let output = Schema::from_fields(
            (0..exprs.len()).map(|i| Field::new(format!("out{i}"), DataType::Int64, false)),
        );
        let op =
            ProjectOp::new_compiled(exprs, &schema, Arc::new(output), OperatorMetrics::new_arc());
        assert_eq!(prefers_whole_columns(&op, &input), Some(prefer_columns));
        assert_eq!(prefers_whole_columns(&op, &selected), Some(false));
        assert_eq!(
            prefers_whole_columns(&op, &input.slice(0, n - 1)),
            Some(false)
        );
        // One materialization per distinct output must suffice even if the
        // whole-column evaluator cannot also reserve its intermediate.
        let buffers = expected.len() - usize::from(alias.is_some());
        let bytes = MutableBuffer::<i64>::allocation_bytes_for_capacity(n)
            + MutableBuffer::<u64>::allocation_bytes_for_capacity(n.div_ceil(64));
        let pool = goose_exec::MemoryPool::new(buffers * bytes);
        let scope = goose_vector::eval_memory::EvalMemoryScope::enter(pool.clone());
        let out = op.process(input.clone()).unwrap();
        assert_eq!(
            out.get_row(64),
            expected
                .into_iter()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
        if let Some(alias) = alias {
            assert_eq!(
                out.column(0).storage_identity().unwrap(),
                out.column(alias).storage_identity().unwrap()
            );
        }
        drop((out, scope));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn dense_bigint_comparisons_preserve_nulls_and_fit_the_bitmap_budget() {
    use ScalarValue::Int64;
    use ScalarValue::Null;

    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Schema::from_fields(["x", "y"].map(|name| Field::nullable(name, DataType::Int64)));
    let n = 4096;
    let column =
        |pattern: [ScalarValue; 4]| pattern.into_iter().cycle().take(n).collect::<Vec<_>>();
    let null = Null(DataType::Int64);
    let input = goose_test_kit::fixtures::row_batch(
        &schema,
        &[
            column([
                Int64(i64::MIN),
                Int64(10),
                null.clone(),
                Int64(i64::MAX - 1),
            ]),
            column([Int64(0), Int64(10), Int64(1), null.clone()]),
        ],
    );
    let selected = input
        .clone()
        .with_selection(SelectivityVector::from_sorted_u32_indices(
            n,
            &[0, 63, 65, 66],
        ));
    let output = Arc::new(Schema::from_fields([Field::nullable(
        "result",
        DataType::Boolean,
    )]));
    let less = [Some(true), Some(false), None, None];
    let greater_or_equal = [Some(false), Some(true), None, None];
    for (expr, prefer_columns, expected) in [
        (col("x").neq(col("y")), true, less),
        (col("x").lt(col("y")), true, less),
        (
            col("x").lte(col("y")),
            true,
            [Some(true), Some(true), None, None],
        ),
        (
            col("x").gt(col("y")),
            true,
            [Some(false), Some(false), None, None],
        ),
        (col("x").gte(col("y")), true, greater_or_equal),
        (
            col("x").eq(lit(10i64)),
            true,
            [Some(false), Some(true), None, Some(false)],
        ),
        ((col("x") + lit(1i64)).lt(col("y")), false, less),
        (col("x").eq(lit(null)), false, [None; 4]),
    ] {
        let op = ProjectOp::new_compiled(
            vec![expr],
            &schema,
            output.clone(),
            OperatorMetrics::new_arc(),
        );
        assert_eq!(prefers_whole_columns(&op, &input), Some(prefer_columns));
        assert_eq!(prefers_whole_columns(&op, &selected), Some(false));
        let check = |batch: &RowVector| {
            let out = op.process(batch.clone()).unwrap();
            assert_eq!(out.selection, batch.selection);
            for row in batch.active_indices() {
                assert_eq!(
                    out.column(0).get_scalar(row),
                    expected[row % 4].map_or(Null(DataType::Boolean), ScalarValue::Boolean)
                );
            }
        };
        check(&input);
        check(&selected);
        // Just the values and validity bitmaps fit. The column evaluator's
        // allocation tracking can require a retry with the lane projection.
        let bytes = 2 * goose_vector::FlatVector::values_buffer_bytes(&DataType::Boolean, n);
        let pool = goose_exec::MemoryPool::new(bytes);
        let scope = goose_vector::eval_memory::EvalMemoryScope::enter(pool.clone());
        check(&input);
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    let aliases = ProjectOp::new_compiled(
        vec![col("x").lt(col("y")); 2],
        &schema,
        Arc::new(Schema::from_fields(
            ["a", "b"].map(|name| Field::nullable(name, DataType::Boolean)),
        )),
        OperatorMetrics::new_arc(),
    );
    assert_eq!(prefers_whole_columns(&aliases, &input), Some(false));
}

#[test]
fn true_division_rounds_wide_integers_only_once() {
    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Arc::new(Schema::from_fields([
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::UInt64, false),
    ]));
    let large = (1i64 << 53) + 1;
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::new_constant(large.into(), 1),
            Vector::new_constant((large as u64).into(), 1),
        ],
    )
    .unwrap();
    let x = goose_ir::col_ref(schema.field(0));
    let y = goose_ir::col_ref(schema.field(1));
    let project = ProjectOp::new_compiled(
        vec![
            binary(x.clone(), BinaryOp::Div, lit(3i64)),
            binary(lit(1i64), BinaryOp::Div, y),
            binary(x, BinaryOp::Div, lit(3f64)),
        ],
        &schema,
        Arc::new(Schema::from_fields(
            ["left", "right", "float"].map(|name| Field::new(name, DataType::Float64, false)),
        )),
        OperatorMetrics::new_arc(),
    );
    let out = project.process(batch).unwrap();
    assert_eq!(
        out.get_row(0),
        [
            ScalarValue::Float64(3_002_399_751_580_331.0),
            ScalarValue::Float64(goose_ir::decimal::integer_division(1, large.into()).unwrap()),
            ScalarValue::Float64(3_002_399_751_580_330.5),
        ]
    );

    // Reuse the tile with a masked zero divisor. Neither the previous quotient
    // nor a dead-lane error should appear in the next dense projection.
    let selected = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &[0i64.into(), i64::MIN.into()]).unwrap(),
            Vector::from_scalars(&DataType::UInt64, &[0u64.into(), u64::MAX.into()]).unwrap(),
        ],
    )
    .unwrap()
    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        false, true,
    ])));
    let cols = eval_lane_outputs(&project, &selected)
        .expect("lane ratio")
        .unwrap();
    assert_eq!(cols[0].get_scalar(0), ScalarValue::Float64(0.0));
    assert_eq!(
        cols[0].get_scalar(1),
        ScalarValue::Float64(i64::MIN as f64 / 3.0)
    );
    assert_eq!(
        cols[1].get_scalar(1),
        ScalarValue::Float64(1.0 / u64::MAX as f64)
    );
}

#[test]
fn mixed_projection_preserves_same_row_error_order() {
    use goose_ir::ErrorCode;

    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Schema::from_fields([
        Field::new("s", DataType::Utf8, false),
        Field::new("d", DataType::Int64, false),
    ])
    .with_global_ids();
    let batch = |s: &str, d| {
        goose_test_kit::fixtures::row_batch(
            &schema,
            &[
                vec![ScalarValue::Utf8(s.into())],
                vec![ScalarValue::Int64(d)],
            ],
        )
    };
    let output = Arc::new(Schema::from_fields(
        ["a", "b", "c"].map(|name| Field::new(name, DataType::Int64, false)),
    ));
    let cast = goose_ir::cast(goose_ir::col_ref(schema.field(0)), DataType::Int64);
    let x = goose_ir::col_ref(schema.field(1));
    let div = binary(lit(1_i64), BinaryOp::IntDiv, x.clone());
    let add = x + lit(1_i64);
    let project =
        |exprs| ProjectOp::new_compiled(exprs, &schema, output.clone(), OperatorMetrics::new_arc());
    // A fallible string cast sits between the two register definitions and lowers directly
    // via `CallVectorFn`, so the lane program preserves exact same-row error order natively.
    let op = project(vec![div.clone(), cast.clone(), add.clone()]);
    let cols = eval_lane_outputs(&op, &batch("7", 1))
        .expect("mixed lane projection")
        .unwrap();
    assert_eq!(cols.len(), 3);
    for (d, first) in [
        (0, ErrorCode::DivisionByZero),
        (i64::MAX, ErrorCode::TypeMismatch),
    ] {
        let input = batch("bad", d);
        let direct = eval_lane_outputs(&op, &input).map(|out| out.unwrap_err().code);
        assert_eq!(direct, Some(first));
        assert_eq!(op.process(input).unwrap_err().code, first);
    }

    // The second tile overflows in the first output. The first tile already
    // failed in the second output, before the deferred cast.
    let op = project(vec![add, div, cast]);
    let mut values = vec![ScalarValue::Int64(1); 65];
    values[0] = ScalarValue::Int64(0);
    values[64] = ScalarValue::Int64(i64::MAX);
    let input = goose_test_kit::fixtures::row_batch(
        &schema,
        &[vec![ScalarValue::Utf8("7".into()); 65], values],
    );
    let err = eval_lane_outputs(&op, &input)
        .expect("the trailing cast cannot precede either fault")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DivisionByZero);
    assert_eq!(op.process(input).unwrap_err().code, err.code);
}

#[test]
fn projected_casts_do_not_hide_distinct_intermediate_overflow() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let input = Vector::from_scalars(&DataType::Int32, &[0i32.into(), i32::MAX.into()]).unwrap();
    let batch = RowVector::new(schema.clone(), vec![input]).unwrap();
    let cast_sum = |data_type| {
        goose_ir::cast(
            goose_ir::Expr::BinaryExpr {
                left: Box::new(goose_ir::col_ref(schema.field(0))),
                op: BinaryOp::Add,
                right: Box::new(lit(1i32)),
                data_type,
            },
            DataType::Float64,
        )
    };
    let output = Arc::new(Schema::from_fields(
        ["a", "b"].map(|name| Field::new(name, DataType::Float64, false)),
    ));
    for enabled in ["0", "1"] {
        let _guard = goose_ir::GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", enabled)
            .build()
            .enter();
        for types in [
            [DataType::Int64, DataType::Int32],
            [DataType::Int32, DataType::Int64],
        ] {
            let op = ProjectOp::new_compiled(
                types.map(cast_sum).to_vec(),
                &schema,
                output.clone(),
                OperatorMetrics::new_arc(),
            );
            let selected = batch
                .clone()
                .with_selection(SelectivityVector::from_sorted_u32_indices(2, &[0]));
            let out = op.process(selected).unwrap();
            assert_eq!(
                out.get_row(0),
                [ScalarValue::Float64(1.0), ScalarValue::Float64(1.0)]
            );
            assert_eq!(
                op.process(batch.clone()).unwrap_err().code,
                goose_ir::ErrorCode::Overflow
            );
        }
    }
}

#[test]
fn decimal_alignment_keeps_explicit_cast_values_and_errors() {
    let schema = Arc::new(Schema::from_fields([
        Field::nullable("a", DataType::Decimal(8, 2)),
        Field::new("b", DataType::Decimal(38, 1), false).with_id(goose_ir::ColumnId(7)),
    ]));
    let wide = DataType::Decimal(38, 2);
    let a = goose_ir::col_ref(schema.field(0));
    let b = goose_ir::col_ref(schema.field(1));
    let cast = goose_ir::cast(b.clone(), wide.clone());
    let output = Arc::new(Schema::from_fields(
        ["sum", "scaled", "alias", "diff"].map(|name| Field::nullable(name, wide.clone())),
    ));
    let op = ProjectOp::new_compiled(
        vec![
            a.clone() + cast.clone(),
            cast,
            goose_ir::cast(col("b"), wide),
            b - a,
        ],
        &schema,
        output,
        OperatorMetrics::new_arc(),
    );
    let batch = |a, b| {
        RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Decimal(8, 2), &[a]).unwrap(),
                Vector::from_scalars(
                    &DataType::Decimal(38, 1),
                    &[ScalarValue::Decimal128(b, 38, 1)],
                )
                .unwrap(),
            ],
        )
        .unwrap()
    };
    for enabled in ["0", "1"] {
        let _guard = goose_ir::GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", enabled)
            .build()
            .enter();
        let valid = batch(ScalarValue::Decimal128(100, 8, 2), 20);
        let out = op.process(valid.clone()).unwrap();
        assert_eq!(
            out.get_row(0),
            [300, 200, 200, 100].map(|value| ScalarValue::Decimal128(value, 38, 2))
        );
        if enabled == "1" {
            eval_lane_outputs(&op, &valid)
                .expect("lane projection")
                .unwrap();
        }
        // An explicit cast must still overflow when the other addend is NULL.
        let overflow = batch(ScalarValue::Null(DataType::Decimal(8, 2)), 10i128.pow(37));
        if enabled == "1" {
            let direct = eval_lane_outputs(&op, &overflow)
                .expect("explicit decimal cast")
                .unwrap_err();
            assert_eq!(direct.code, goose_ir::ErrorCode::Overflow);
        }
        assert_eq!(
            op.process(overflow).unwrap_err().code,
            goose_ir::ErrorCode::Overflow
        );
    }
}

#[test]
fn case_without_else_keeps_only_the_matching_payloads() {
    use ScalarValue::Boolean;
    use ScalarValue::Decimal128;
    use ScalarValue::Int64;
    use ScalarValue::Null;

    let _guard = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let schema = Schema::from_fields([
        Field::nullable("p", DataType::Boolean),
        Field::nullable("n", DataType::Int64),
        Field::nullable("d", DataType::Decimal(38, 0)),
    ])
    .with_global_ids();
    let p = goose_ir::col_ref(schema.field(0));
    let cases = schema
        .fields
        .iter()
        .map(|field| goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(p.clone(), goose_ir::col_ref(field))],
            else_expr: None,
            data_type: field.data_type.clone(),
        })
        .collect();
    let op = ProjectOp::new_compiled(
        cases,
        &schema,
        Arc::new(schema.clone()),
        OperatorMetrics::new_arc(),
    );
    let mut columns = [const { Vec::new() }; 3];
    for i in 0..65_i64 {
        columns[0]
            .push([Boolean(true), Boolean(false), Null(DataType::Boolean)][i as usize % 3].clone());
        columns[1].push(if i % 5 == 0 {
            Null(DataType::Int64)
        } else {
            Int64(i - 20)
        });
        columns[2].push(Decimal128((1_i128 << 92) - i128::from(i), 38, 0));
    }
    let batch = goose_test_kit::fixtures::row_batch(&schema, &columns);
    let outputs = eval_lane_outputs(&op, &batch).expect("lane CASE").unwrap();
    assert_eq!(outputs.len(), schema.len());
    for (i, column) in outputs.iter().enumerate() {
        for row in 0..batch.num_rows {
            let expected = if columns[0][row] == Boolean(true) {
                columns[i][row].clone()
            } else {
                Null(schema.field(i).data_type.clone())
            };
            assert_eq!(column.get_scalar(row), expected, "output {i}, row {row}");
        }
    }
}
