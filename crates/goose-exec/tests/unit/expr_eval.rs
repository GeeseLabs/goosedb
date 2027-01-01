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

mod arithmetic_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_exec::test_utils::expr_compile::eval_expr_with_active;
    use goose_exec::test_utils::operators::hash_agg::filtered::adjusted_decimal_product;
    use goose_exec::test_utils::operators::hash_agg::filtered::same_fixed_point_operand;
    use goose_function::FuncRegistry;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    #[test]
    fn adjusted_decimal_product_preserves_bound_types_and_fallback_errors() {
        let dt = DataType::Decimal(18, 2);
        let schema = Arc::new(Schema::new(vec![
            goose_ir::Field::new("v", dt.clone(), true),
            goose_ir::Field::new("m", DataType::Decimal(36, 1), true),
        ]));
        let dec = |p, s, values: &[Option<i128>]| {
            let dt = DataType::Decimal(p, s);
            let values = values
                .iter()
                .map(|v| {
                    v.map_or_else(
                        || ScalarValue::Null(dt.clone()),
                        |v| ScalarValue::Decimal128(v, p, s),
                    )
                })
                .collect::<Vec<_>>();
            Vector::from_scalars(&dt, &values).unwrap()
        };
        let batch = |inputs: &[Option<i128>], factors: &[Option<i128>]| {
            RowVector::new(
                schema.clone(),
                vec![dec(18, 2, inputs), dec(36, 1, factors)],
            )
            .unwrap()
        };
        let col = goose_ir::col_typed(None, "v", dt.clone());
        let multiplier = goose_ir::col_typed(None, "m", DataType::Decimal(36, 1));
        let binary = |left: Expr, op, right: Expr, data_type| Expr::BinaryExpr {
            left: Box::new(left),
            op,
            right: Box::new(right),
            data_type,
        };
        let lit = goose_ir::lit(1i64);
        let intermediate = DataType::Decimal(5, 2);
        let output = DataType::Decimal(36, 3);
        let dense = batch(
            &[Some(19), Some(-192), Some(37)],
            &[Some(600), Some(1_i128 << 70), Some(-900)],
        );
        for (op, left_constant) in [
            (BinaryOp::Add, true),
            (BinaryOp::Add, false),
            (BinaryOp::Sub, true),
            (BinaryOp::Sub, false),
        ] {
            let (l, r) = if left_constant {
                (&lit, &col)
            } else {
                (&col, &lit)
            };
            let adjustment = binary(l.clone(), op, r.clone(), intermediate.clone());
            let a = eval_expr(&adjustment, &dense).unwrap();
            let expected = FuncRegistry::get()
                .eval_binary(BinaryOp::Mul, &a, &dense.columns[1], None, &output)
                .unwrap();
            for operands in [[&adjustment, &multiplier], [&multiplier, &adjustment]] {
                let result =
                    adjusted_decimal_product(operands, [None, None], &output, &dense, None)
                        .unwrap();
                assert_eq!(result.data_type(), output);
                for row in 0..dense.num_rows {
                    assert_eq!(result.get_scalar(row), expected.get_scalar(row));
                }
            }
            // A prior aggregate's materialized factor may stand in for a compound expression.
            let reused = adjusted_decimal_product(
                [&adjustment, &adjustment],
                [Some(&dense.columns[1]), None],
                &output,
                &dense,
                None,
            )
            .unwrap();
            assert_eq!(reused.get_scalar(1), expected.get_scalar(1));
        }
        let adjustment = binary(col, BinaryOp::Add, lit, intermediate);
        let outer = binary(
            multiplier.clone(),
            BinaryOp::Mul,
            adjustment.clone(),
            output.clone(),
        );
        let invalid = batch(&[Some(1), Some(99_999)], &[Some(1_i128 << 100), None]);
        assert!(
            adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &invalid,
                None
            )
            .is_none()
        );
        let error = eval_expr(&outer, &invalid).unwrap_err();
        let expected = eval_expr(&adjustment, &invalid).unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
        // The first outer product overflows, but the ordinary inner kernel scans
        // the full batch first and reports its second-row overflow instead.
        let precedence = batch(&[Some(1), Some(99_999)], &[Some(10_i128.pow(35)), Some(1)]);
        let outer_error = eval_expr(&outer, &precedence).unwrap_err();
        let inner_error = eval_expr(&adjustment, &precedence).unwrap_err();
        assert_eq!(outer_error.to_string(), inner_error.to_string());
        let mask = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&[true, false]));
        let result = eval_expr_with_active(&outer, &invalid, Some(&mask)).unwrap();
        assert_eq!(
            result.get_scalar(0),
            ScalarValue::Decimal128((1_i128 << 100) * 101, 36, 3)
        );
        assert!(result.get_scalar(1).is_null());
        // Exercise the batched narrow path and its checked fallback with a dead overflow.
        for last in [19, i128::MAX] {
            let mut inputs = vec![Some(-19); 64];
            inputs[63] = Some(last);
            let data = batch(&inputs, &[Some(-600); 64]);
            let mut keep = vec![true; 64];
            keep[63] = false;
            let mask = SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(&keep));
            let fused = adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &data,
                Some(&mask),
            )
            .unwrap();
            assert_eq!(fused.get_scalar(5), ScalarValue::Decimal128(-48_600, 36, 3));
            assert!(fused.get_scalar(63).is_null());
        }
        let overflow = batch(&[Some(99_999)], &[Some(0)]);
        assert!(
            adjusted_decimal_product(
                [&multiplier, &adjustment],
                [None, None],
                &output,
                &overflow,
                None
            )
            .is_none()
        );
        assert!(eval_expr(&outer, &overflow).is_err());
        let rounded = DataType::Decimal(30, 2);
        assert!(
            adjusted_decimal_product(
                [&adjustment, &multiplier],
                [None, None],
                &rounded,
                &dense,
                None
            )
            .is_none()
        );
        let inner = eval_expr(&adjustment, &dense).unwrap();
        let expected = FuncRegistry::get()
            .eval_binary(BinaryOp::Mul, &inner, &dense.columns[1], None, &rounded)
            .unwrap();
        let actual = eval_expr(
            &binary(adjustment, BinaryOp::Mul, multiplier, rounded),
            &dense,
        )
        .unwrap();
        for row in 0..dense.num_rows {
            assert_eq!(actual.get_scalar(row), expected.get_scalar(row));
        }
    }

    #[test]
    fn repeated_operands_respect_names_in_schemas_without_ids() {
        let schema = Arc::new(Schema::new(vec![
            goose_ir::Field::new("a", DataType::Int64, false),
            goose_ir::Field::new("b", DataType::Int64, false),
        ]));
        let batch = RowVector::new(
            schema,
            vec![
                Vector::new_constant(ScalarValue::Int64(1), 1),
                Vector::new_constant(ScalarValue::Int64(8), 1),
            ],
        )
        .unwrap();
        let term = |name| {
            goose_ir::binary(
                goose_ir::col_with_id(goose_ir::ColumnId(1), None, name, DataType::Int64),
                BinaryOp::Mul,
                goose_ir::lit(3_i64),
            )
        };
        let left = term("a");
        let right = term("b");
        assert_eq!(left, right);
        assert!(same_fixed_point_operand(&left, &left));
        assert!(!same_fixed_point_operand(&left, &right));
        let expr = goose_ir::binary(left, BinaryOp::Add, right);
        assert_eq!(
            eval_expr(&expr, &batch).unwrap().get_scalar(0),
            ScalarValue::Int64(27)
        );
    }
}

mod case_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_exec::test_utils::expr_compile::eval_expr_with_active;
    use goose_exec::test_utils::expr_compile::eval_filter;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::Bitmap;
    use goose_vector::MutableBitmap;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    fn membership(values: Vector, list: &[Expr], negated: bool) -> Vector {
        let schema = Arc::new(Schema::new(vec![Field::new("v", values.data_type(), true)]));
        let batch = RowVector::new(schema, vec![values]).unwrap();
        let expr = Expr::InList {
            expr: Box::new(col("v")),
            list: list.to_vec(),
            negated,
        };
        eval_expr(&expr, &batch).unwrap()
    }

    #[test]
    fn masked_case_binds_qualified_columns_with_dots_before_gathering() {
        let ty = DataType::Int64;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a.b", ty.clone(), false).with_qualifier("q"),
            Field::new("a.b", ty.clone(), false),
        ]));
        let values = |a: i64, b: i64| Vector::from_scalars(&ty, &[a.into(), b.into()]).unwrap();
        let batch = RowVector::new(schema, vec![values(0, 2), values(9, 9)]).unwrap();
        let column = goose_ir::qualified_col("q", "a.b");
        let expr = Expr::Case {
            operand: None,
            when_then: vec![
                (column.clone().eq(lit(0i64)), lit(-1i64)),
                (
                    lit(true),
                    goose_ir::binary(lit(6i64), BinaryOp::IntDiv, column),
                ),
            ],
            else_expr: None,
            data_type: DataType::Int64,
        };
        let value = eval_expr(&expr, &batch).unwrap();
        assert_eq!(
            [value.get_scalar(0), value.get_scalar(1)],
            [(-1i64).into(), 3i64.into()]
        );
    }

    #[test]
    fn native_literal_membership_matches_predicate_equality_for_each_type() {
        use ScalarValue::*;
        for (a, b, miss) in [
            (Boolean(true), Boolean(false), Boolean(true)),
            (Date32(-4), Date32(0), Date32(3)),
            (TimestampMicros(-1), TimestampMicros(9), TimestampMicros(12)),
            (Float32(-0.), Float32(f32::NAN), Float32(3.)),
            (
                Float64(-0.),
                Float64(f64::from_bits(0xfff8000000000001)),
                Float64(3.),
            ),
        ] {
            let ty = a.data_type();
            let positive_zero = match &a {
                Float32(_) => Float32(0.),
                Float64(_) => Float64(0.),
                _ => a.clone(),
            };
            let values = [positive_zero, b.clone(), miss, Null(ty.clone())];
            let keys = [a, b, Null(ty.clone())];
            let items: Vec<_> = keys.iter().cloned().map(lit).collect();
            for negate in [false, true] {
                let output =
                    membership(Vector::from_scalars(&ty, &values).unwrap(), &items, negate);
                for (r, v) in values.iter().enumerate() {
                    let found = keys
                        .iter()
                        .any(|k| k.sql_partial_cmp(v).is_some_and(|o| o.is_eq()));
                    let expected = if found {
                        Boolean(!negate)
                    } else {
                        Null(DataType::Boolean)
                    };
                    assert_eq!(output.get_scalar(r), expected);
                }
            }
        }
    }

    #[test]
    fn selected_case_masks_inactive_rows_and_skips_their_errors() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let null = ScalarValue::Null(DataType::Int64);
        let vals = vec![0i64.into(), 1i64.into(), 2i64.into(), null.clone()];
        let batch = RowVector::new(
            schema,
            vec![Vector::from_scalars(&DataType::Int64, &vals).unwrap()],
        )
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            false, true, true, true,
        ])));
        let safe = col("v").eq(lit(1i64));
        let guarded = goose_ir::binary(lit(4i64), BinaryOp::IntDiv, col("v")).eq(lit(4i64));
        for predicate in [safe, guarded] {
            for otherwise in [Some(lit(7i64)), None] {
                let miss = otherwise
                    .as_ref()
                    .map_or_else(|| null.clone(), |_| 7i64.into());
                let expr = Expr::Case {
                    operand: None,
                    when_then: vec![(predicate.clone(), col("v"))],
                    else_expr: otherwise.map(Box::new),
                    data_type: DataType::Int64,
                };
                let result = eval_expr(&expr, &batch).unwrap();
                assert_eq!(
                    (0..4).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
                    [null.clone(), 1i64.into(), miss.clone(), miss]
                );
            }
        }
    }

    #[test]
    fn literal_membership_preserves_unknown_and_lossy_casts() {
        let input = Vector::from_scalars(
            &DataType::Int32,
            &[1i32.into(), 2i32.into(), ScalarValue::Null(DataType::Int32)],
        )
        .unwrap();
        let null = ScalarValue::Null(DataType::Boolean);
        for negated in [false, true] {
            let list = [lit(1i64), lit(ScalarValue::Null(DataType::Int64))];
            let result = membership(input.clone(), &list, negated);
            assert_eq!(
                (0..3).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
                [(!negated).into(), null.clone(), null.clone()]
            );
        }
        // 1.5 has no exact INT32 value, so no row can equal it.
        let lossy = membership(input, &[lit(ScalarValue::Decimal128(15, 2, 1))], false);
        assert_eq!(
            (0..3).map(|i| lossy.get_scalar(i)).collect::<Vec<_>>(),
            [false.into(), false.into(), null]
        );
        let longs = ["alpha_longer_than_inline", "missing_long_literal"];
        let strings = Vector::from_scalars(
            &DataType::Utf8,
            &longs
                .iter()
                .map(|v| ScalarValue::Utf8(v.to_string()))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let list = ["a", "b", "c", "d", longs[0]].map(lit);
        let v = membership(strings, &list, false);
        assert_eq!(
            [v.get_scalar(0), v.get_scalar(1)],
            [true.into(), false.into()]
        );
    }

    #[test]
    fn filter_or_only_evaluates_unresolved_active_rows() {
        let ty = DataType::Int64;
        let schema = Arc::new(Schema::new(vec![Field::new("n", ty.clone(), true)]));
        let values = Vector::from_scalars(
            &ty,
            &[
                ScalarValue::Int64(0),
                ScalarValue::Int64(4),
                ScalarValue::Int64(2),
                ScalarValue::Null(ty.clone()),
                ScalarValue::Int64(0),
            ],
        )
        .unwrap();
        let active =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false]));
        let left = col("n").eq(lit(0i64));
        let quotient = goose_ir::binary(lit(8i64), BinaryOp::IntDiv, col("n")).eq(lit(4i64));
        let predicate = goose_ir::binary(left.clone(), BinaryOp::Or, quotient.clone());
        let batch = RowVector::new(schema, vec![values])
            .unwrap()
            .with_selection(active);
        assert_eq!(
            eval_filter(&predicate, &batch).unwrap().to_indices(),
            vec![0, 2]
        );
        let projected = eval_expr(&predicate, &batch).unwrap();
        assert_eq!(
            (0..5).map(|r| projected.get_scalar(r)).collect::<Vec<_>>(),
            vec![
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Null(DataType::Boolean),
            ]
        );
        let guarded = goose_ir::binary(col("n").neq(lit(0i64)), BinaryOp::And, quotient.clone());
        let projected = eval_expr(&guarded, &batch).unwrap();
        assert_eq!(projected.get_scalar(0), ScalarValue::Boolean(false));
        assert!(projected.is_null(3));
        // An UNKNOWN left side is still eligible when the right side is TRUE.
        let with_null = goose_ir::binary(left, BinaryOp::Or, Expr::IsNull(Box::new(col("n"))));
        assert_eq!(
            eval_filter(&with_null, &batch).unwrap().to_indices(),
            vec![0, 3]
        );
        // If left does not claim zero, the right-hand error must remain visible.
        let unguarded = goose_ir::binary(col("n").eq(lit(1i64)), BinaryOp::Or, quotient);
        assert_eq!(
            eval_filter(&unguarded, &batch).unwrap_err().code,
            goose_ir::ErrorCode::DivisionByZero
        );
    }

    #[test]
    fn and_and_case_respect_the_narrower_selection() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values =
            Vector::from_scalars(&DataType::Int64, &[0, 2, 4].map(ScalarValue::Int64)).unwrap();
        let mut selected = MutableBitmap::with_capacity(3);
        for bit in [true, true, false] {
            selected.push(bit);
        }
        let batch = RowVector::new(schema, vec![values])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(selected.freeze()));
        let denominator = col("n");
        let quotient = goose_ir::binary(lit(8i64), BinaryOp::IntDiv, denominator.clone());
        let predicate = goose_ir::binary(
            denominator.eq(lit(2i64)),
            BinaryOp::And,
            quotient.clone().eq(lit(4i64)),
        );
        assert_eq!(
            eval_filter(&predicate, &batch).unwrap().to_indices(),
            vec![1]
        );

        let mut only_two = MutableBitmap::with_capacity(3);
        for bit in [false, true, true] {
            only_two.push(bit);
        }
        let result = eval_expr_with_active(
            &Expr::Case {
                operand: None,
                when_then: vec![(lit(true), quotient)],
                else_expr: None,
                data_type: DataType::Int64,
            },
            &batch,
            Some(&SelectivityVector::from_bitmap(only_two.freeze())),
        )
        .unwrap();
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(4));
        assert!(result.is_null(0));
        assert!(result.is_null(2));
    }

    #[test]
    fn try_bisects_value_errors_and_leaves_invalid_schema_errors_visible() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(0),
                ScalarValue::Int64(2),
                ScalarValue::Int64(0),
                ScalarValue::Int64(4),
            ],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![values]).unwrap();
        let expr = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("n"),
        )));
        let result = eval_expr(&expr, &batch).unwrap();
        assert_eq!(
            (0..4).map(|i| result.get_scalar(i)).collect::<Vec<_>>(),
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(4),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(2),
            ]
        );
        let mut selected = MutableBitmap::new_all_unset(4);
        selected.set(1);
        selected.set(3);
        let result = eval_expr_with_active(
            &expr,
            &batch,
            Some(&SelectivityVector::from_bitmap(selected.freeze())),
        )
        .unwrap();
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(4));
        assert_eq!(result.get_scalar(3), ScalarValue::Int64(2));
        let invalid = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("missing"),
        )));
        assert!(
            eval_expr(&invalid, &batch)
                .unwrap_err()
                .message
                .contains("missing")
        );
    }

    #[test]
    fn try_intersects_selection_and_stops_recovery_on_expired_deadline() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let values = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(4),
                ScalarValue::Int64(0),
            ],
        )
        .unwrap();
        let mask = |indices: &[usize]| {
            let mut bitmap = MutableBitmap::new_all_unset(3);
            for &index in indices {
                bitmap.set(index);
            }
            SelectivityVector::from_bitmap(bitmap.freeze())
        };
        let batch = RowVector::new(schema, vec![values])
            .unwrap()
            .with_selection(mask(&[1, 2]));
        let expr = Expr::Try(Box::new(goose_ir::binary(
            lit(8i64),
            BinaryOp::IntDiv,
            col("n"),
        )));
        let result = eval_expr_with_active(&expr, &batch, Some(&mask(&[0, 1]))).unwrap();
        assert!(result.is_null(0));
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(2));
        assert!(result.is_null(2));

        let full_batch = batch.clone().with_selection(SelectivityVector::all(3));
        let result = eval_expr(&expr, &full_batch).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Int64(4));
        assert_eq!(result.get_scalar(1), ScalarValue::Int64(2));
        assert!(result.is_null(2));

        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        for batch in [&batch, &full_batch] {
            let error = eval_expr(&expr, batch).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        }
    }
}
