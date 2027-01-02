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

mod tests {
    use std::sync::Arc;

    use goose_exec::expr_compile::ExprCompiler;
    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_exec::test_utils::expr_compile::prepare::simple_predicate;
    use goose_exec::test_utils::ext::CompiledProgramTestExt;
    use goose_exec::test_utils::operators::hash_agg::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::filtered::*;
    use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
    use goose_exec::test_utils::operators::hash_agg::slot::ColumnarAccs;
    use goose_ir::AggFunc;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::sum;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use crate::unit::operators::scalar_batch;

    fn mask_id(arg: &Argument, rows: &[u32]) -> usize {
        let Argument::Filtered { selected, .. } = arg else {
            panic!()
        };
        assert_eq!(selected.to_indices(), rows);
        let mut id = None;
        selected
            .bitmap()
            .unwrap()
            .visit_allocation(&mut |ptr, _| id = Some(ptr));
        id.unwrap()
    }

    #[test]
    fn compiled_filters_and_case_share_one_mask_and_ordinary_outputs_share_vectors() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 2i64.into()]]);
        let pred = col("v").gt(lit(0i64));
        let value = goose_ir::cast(col("v"), DataType::Float64);
        let case = Expr::Case {
            operand: None,
            when_then: vec![(pred.clone(), lit(1i64))],
            else_expr: None,
            data_type: DataType::Int64,
        };
        let mut specs = [
            sum(col("v")),
            sum(value.clone()),
            sum(case),
            goose_ir::avg(value),
        ]
        .map(|e| AggSpec::from_expr(&e, &schema).unwrap());
        specs[0].filter_expr = Some(pred);
        let specs = Arc::new(specs.to_vec());
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert!(p.compiled_filters[0].is_some() && p.compiled_filters[2].is_some());
        assert_eq!(p.compiled_ordinary_segments.len(), 1);
        assert_eq!(p.compiled_ordinary_segments[0].program.len(), 2);
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        assert_eq!(mask_id(&args[0], &[1]), mask_id(&args[2], &[1]));
        assert!(matches!((&args[1], &args[3]),
            (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) if a.storage_identity() == b.storage_identity()));
    }

    #[test]
    fn filtered_distinct_shares_checked_columns_and_keeps_unmatched_groups() {
        use ScalarValue::Int64;
        use ScalarValue::Null;

        let schema = Arc::new(Schema::new(vec![
            Field::nullable("x", DataType::Int64),
            Field::nullable("p", DataType::Boolean),
        ]));
        let x = goose_ir::col_ref(schema.field(0));
        let mut specs = [
            sum(x.clone()),
            goose_ir::count_distinct(x),
            goose_ir::count_star(),
        ]
        .map(|e| AggSpec::from_expr(&e, &schema).unwrap());
        for spec in &mut specs[..2] {
            spec.distinct = true;
            spec.filter_expr = Some(goose_ir::col_ref(schema.field(1)));
        }
        let specs = Arc::new(specs.to_vec());
        let prepared =
            PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        let [segment] = prepared.compiled_ordinary_segments.as_slice() else {
            panic!("expected one shared argument program")
        };
        assert_eq!(
            (
                segment.program.len(),
                segment.program.block_ref().nodes.len()
            ),
            (2, 1)
        );
        let input = scalar_batch(
            schema.clone(),
            &[
                &[
                    Int64(9),
                    Int64(2),
                    Null(DataType::Int64),
                    Int64(2),
                    Int64(4),
                    Int64(8),
                ],
                &[
                    true.into(),
                    true.into(),
                    true.into(),
                    true.into(),
                    false.into(),
                    Null(DataType::Boolean),
                ],
            ],
        );
        let mut dictionary = input.clone();
        dictionary.columns[0] = Vector::from_dictionary(
            goose_vector::AlignedBuffer::from_slice(&[0, 1, 2, 3, 4, 5]),
            input.column(0).clone(),
            None,
        )
        .unwrap();
        let reordered = RowVector::new(
            Arc::new(Schema::new(vec![
                schema.field(1).clone(),
                schema.field(0).clone(),
            ])),
            vec![input.column(1).clone(), input.column(0).clone()],
        )
        .unwrap();
        let rows = [1, 2, 3, 4, 5];
        for (batch, direct) in [(input, true), (dictionary, false), (reordered, false)] {
            let batch =
                batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                    false, true, true, true, true, true,
                ])));
            let args = arguments_for_execution(&specs, &batch, Some(&prepared), true).unwrap();
            assert_eq!(mask_id(&args[0], &[1, 2, 3]), mask_id(&args[1], &[1, 2, 3]));
            for arg in &args[..2] {
                let Argument::Filtered { value, .. } = arg else {
                    panic!()
                };
                match value {
                    Value::Column(v) if direct => {
                        assert_eq!(v.storage_identity(), batch.column(0).storage_identity());
                    }
                    Value::Compact { .. } if !direct => {}
                    _ => panic!("unexpected filtered argument layout"),
                }
            }
            let mut acc = ColumnarAccs::new(specs.clone());
            acc.push_group();
            acc.push_group();
            update(&mut acc, rows.len(), Some(&[0, 0, 0, 1, 1]), &rows, &args);
            let out = acc.emit_columns(0, 2, HashAggMode::Single).unwrap();
            let row = |r| out.iter().map(|v| v.get_scalar(r)).collect::<Vec<_>>();
            assert_eq!(row(0), [Int64(2), Int64(1), Int64(3)]);
            assert_eq!(row(1), [Null(DataType::Int64), Int64(0), Int64(2)]);
        }
    }

    #[test]
    fn compiled_failures_follow_spec_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 1i64.into()]]);
        let mut specs = [
            sum(binary(lit(4i64), BinaryOp::IntDiv, col("v"))),
            sum(col("v").add(lit(i64::MAX))),
        ]
        .map(|e| AggSpec::from_expr(&e, &schema).unwrap());
        for code in [
            goose_ir::ErrorCode::DivisionByZero,
            goose_ir::ErrorCode::Overflow,
        ] {
            let current = Arc::new(specs.to_vec());
            let p = PreparedArguments::compile_with_schema(&current, false, Some(&schema)).unwrap();
            assert!(p.compiled_ordinary_fallible.iter().all(Option::is_some));
            let Err(error) = arguments_for_execution(&current, &batch, Some(&p), true) else {
                panic!()
            };
            assert_eq!(error.code, code);
            specs.reverse();
        }
    }

    #[test]
    fn decimal_and_integer_specializations_keep_priority() {
        let dt = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("d", dt.clone(), false)]));
        let d = goose_ir::col_ref(schema.field(0));
        let adjusted = d.clone().sub(lit(ScalarValue::Decimal128(100, 8, 2)));
        let specs = Arc::new(
            [sum(d.clone()), sum(d.mul(adjusted))]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        let batch = RowVector::new(schema, vec![Vector::new_constant(250i64.into(), 1)]).unwrap();
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        assert!(
            matches!(&args[0], Argument::Ordinary(Some(v)) if v.storage_identity() == batch.column(0).storage_identity())
        );
        let wide = arguments_for_execution(&specs, &batch, Some(&p), false).unwrap();
        assert!(matches!(&wide[0], Argument::Ordinary(Some(v)) if v.data_type() == dt));

        let schema = Schema::new(vec![
            Field::new("i", DataType::Int32, false),
            Field::new("v", DataType::Int64, false),
        ]);
        let shifted =
            goose_ir::cast(goose_ir::col_ref(schema.field(0)), DataType::Int64).add(lit(1i64));
        let term = |n: i64| goose_ir::col_ref(schema.field(1)).mul(lit(n));
        let specs = Arc::new(
            [sum(shifted), sum(term(3).add(term(7)).sub(term(3)))]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, true, Some(&schema)).unwrap();
        assert!(matches!(p.programs[0], Some(Program::ShiftedSum(_))));
        // Shared integer subexpressions use the compiled DAG of the fallible argument.
        assert!(p.programs[1].is_none());
        assert!(p.compiled_ordinary_segments.is_empty());
        assert!(p.compiled_ordinary_fallible[0].is_none());
        assert!(p.compiled_ordinary_fallible[1].is_some());
    }

    #[test]
    fn non_simple_fallible_filter_preserves_strict_errors() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, true),
            Field::new("d", DataType::Int64, false),
            Field::new("q", DataType::Boolean, false),
        ]));
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[ScalarValue::Null(DataType::Boolean), true.into()],
                &[0i64.into(), 2i64.into()],
                &[false.into(), true.into()],
            ],
        );
        let pred = col("p")
            .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
            .or(col("q"));
        let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        spec.filter_expr = Some(pred);
        let specs = Arc::new(vec![spec]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert!(matches!(
            p.compiled_filters[0],
            Some(CompiledPredicate::Leaf {
                use_filter: false,
                ..
            })
        ));
        let err = arguments_for_execution(&specs, &batch, Some(&p), true)
            .err()
            .expect("NULL AND (8 DIV 0 > 0) OR FALSE must raise DivisionByZero");
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);

        // Top-level AND still short-circuits NULL left rows before evaluating fallible right.
        let top_and = col("p").and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)));
        let mut and_spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        and_spec.filter_expr = Some(top_and);
        let and_specs = Arc::new(vec![and_spec]);
        let p_and =
            PreparedArguments::compile_with_schema(&and_specs, false, Some(&schema)).unwrap();
        assert!(matches!(
            p_and.compiled_filters[0],
            Some(CompiledPredicate::And(..))
        ));
        let args = arguments_for_execution(&and_specs, &batch, Some(&p_and), true).unwrap();
        let Argument::Filtered { selected, .. } = &args[0] else {
            panic!()
        };
        assert_eq!(selected.to_indices(), [1]);
    }

    #[test]
    fn right_conjunct_non_simple_fallible_filter_uses_filter_semantics() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Boolean, false),
            Field::new("p", DataType::Boolean, true),
            Field::new("d", DataType::Int64, false),
            Field::new("q", DataType::Boolean, false),
        ]));
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[true.into()],
                &[ScalarValue::Null(DataType::Boolean)],
                &[0i64.into()],
                &[true.into()],
            ],
        );
        let pred = col("g").and(
            col("p")
                .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
                .or(col("q")),
        );
        let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        spec.filter_expr = Some(pred);
        let specs = Arc::new(vec![spec]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        for args in [
            arguments_for_execution(&specs, &batch, Some(&p), true).unwrap(),
            arguments(&specs, &batch).unwrap(),
        ] {
            let Argument::Filtered { selected, .. } = &args[0] else {
                panic!()
            };
            assert_eq!(selected.to_indices(), [0]);
        }

        // Aliased fallible right conjunct consistently short-circuits across both paths.
        let aliased_pred = col("g").and(
            col("p")
                .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
                .or(col("q")),
        );
        let mut aliased_spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        aliased_spec.filter_expr = Some(aliased_pred);
        let aliased_specs = Arc::new(vec![aliased_spec]);
        let p_aliased =
            PreparedArguments::compile_with_schema(&aliased_specs, false, Some(&schema));
        for args in [
            arguments_for_execution(&aliased_specs, &batch, p_aliased.as_ref(), true).unwrap(),
            arguments(&aliased_specs, &batch).unwrap(),
        ] {
            let Argument::Filtered { selected, .. } = &args[0] else {
                panic!()
            };
            assert_eq!(selected.to_indices(), [0]);
        }
    }

    #[test]
    fn out_of_contract_decimal_right_conjunct_is_not_widened() {
        let dec2 = DataType::Decimal(2, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, false),
            Field::new("d", dec2.clone(), false),
        ]));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Boolean, &[true.into(), false.into()]).unwrap(),
                Vector::Flat(FlatVector::Decimal128 {
                    values: goose_vector::AlignedBuffer::from_slice(&[1i128, 1000i128]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                }),
            ],
        )
        .unwrap();
        for d_ref in [col("d"), goose_ir::col_typed(None, "d", dec2.clone())] {
            let pred = col("p").and(
                d_ref
                    .clone()
                    .add(d_ref)
                    .gt(lit(ScalarValue::Decimal128(0, 3, 0))),
            );
            let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
            spec.filter_expr = Some(pred);
            let specs = Arc::new(vec![spec]);
            let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
            for args in [
                arguments_for_execution(&specs, &batch, Some(&p), true).unwrap(),
                arguments(&specs, &batch).unwrap(),
            ] {
                let Argument::Filtered { selected, .. } = &args[0] else {
                    panic!()
                };
                assert_eq!(selected.to_indices(), [0]);
            }
        }
    }

    #[test]
    fn uncompilable_ordinary_spec_splits_shared_segments() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let mut mid = AggSpec::from_expr(&sum(col("v")), &schema).unwrap();
        let uncompilable = Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "missing_col".to_string(),
            data_type: DataType::Int64,
        }
        .add(lit(1i64));
        assert!(ExprCompiler::compile_one(&uncompilable, &schema).is_err());
        mid.arg_expr = Some(uncompilable);
        let specs = Arc::new(vec![
            AggSpec::from_expr(&sum(goose_ir::cast(col("v"), DataType::Float64)), &schema).unwrap(),
            mid,
            AggSpec::from_expr(
                &sum(goose_ir::cast(col("v"), DataType::Float64).add(lit(1.0f64))),
                &schema,
            )
            .unwrap(),
        ]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert_eq!(p.compiled_ordinary_segments.len(), 2);
        assert!(p.compiled_ordinary_fallible[1].is_none());
    }

    #[test]
    fn fallible_barrier_keeps_spec_error_order_under_out_of_contract_decimal() {
        let dec2 = DataType::Decimal(2, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, false),
            Field::new("d", dec2.clone(), false),
        ]));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Int64, &[0i64.into()]).unwrap(),
                Vector::Flat(FlatVector::Decimal128 {
                    values: goose_vector::AlignedBuffer::from_slice(&[1000i128]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                }),
            ],
        )
        .unwrap();
        // Three-spec chain: shared infallible spec first, failing division second,
        // overflowing out-of-contract decimal addition third (must be segmented after spec 1).
        let specs = Arc::new(
            [
                sum(goose_ir::cast(col("v"), DataType::Float64)),
                sum(binary(lit(4i64), BinaryOp::IntDiv, col("v"))),
                sum(col("d").add(col("d"))),
            ]
            .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
            .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert_eq!(p.compiled_ordinary_segments.len(), 2);
        let err = arguments_for_execution(&specs, &batch, Some(&p), true)
            .err()
            .expect("earlier division-by-zero must report before later decimal addition");
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    }

    #[test]
    fn mask_cache_distinguishes_signed_zero_and_column_binding_names() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let batch = scalar_batch(schema.clone(), &[&[1i64.into()], &[8i64.into()]]);
        let neg_zero = goose_ir::cast(lit(-0.0f64), DataType::Utf8).eq(lit("-0"));
        let pos_zero = goose_ir::cast(lit(0.0f64), DataType::Utf8).eq(lit("-0"));
        let mut s1 = AggSpec::from_expr(&sum(col("a")), &schema).unwrap();
        s1.filter_expr = Some(neg_zero);
        let mut s2 = AggSpec::from_expr(&sum(col("a")), &schema).unwrap();
        s2.filter_expr = Some(pos_zero);
        // Same ColumnId(1) against an ID-less schema resolves distinct columns by name.
        let col_a = Expr::Column {
            id: goose_ir::ColumnId(1),
            qualifier: None,
            name: "a".to_string(),
            data_type: DataType::Int64,
        };
        let col_b = Expr::Column {
            id: goose_ir::ColumnId(1),
            qualifier: None,
            name: "b".to_string(),
            data_type: DataType::Int64,
        };
        let mut s3 = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        s3.filter_expr = Some(col_a.gt(lit(5i64)));
        let mut s4 = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        s4.filter_expr = Some(col_b.gt(lit(5i64)));
        let specs = Arc::new(vec![s1, s2, s3, s4]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        let mask = |arg: &Argument| {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            selected.to_indices()
        };
        assert_eq!(mask(&args[0]), [0]);
        assert!(mask(&args[1]).is_empty());
        assert!(mask(&args[2]).is_empty());
        assert_eq!(mask(&args[3]), [0]);
    }

    #[test]
    fn batch_extrema_match_scalar_order_and_keep_first_tie() {
        use goose_ir::ScalarValue::*;
        use goose_ir::variant::VariantValue;

        for (lo, hi) in [
            (Boolean(false), Boolean(true)),
            (Int8(i8::MIN), Int8(i8::MAX)),
            (Int16(i16::MIN), Int16(i16::MAX)),
            (Int32(i32::MIN), Int32(i32::MAX)),
            (Int64(i64::MIN), Int64(i64::MAX)),
            (UInt8(0), UInt8(u8::MAX)),
            (UInt16(0), UInt16(u16::MAX)),
            (UInt32(0), UInt32(u32::MAX)),
            (UInt64(0), UInt64(u64::MAX)),
            (Float32(f32::INFINITY), Float32(f32::NAN)),
            (Float64(-0.0), Float64(0.0)),
            (Float64(f64::NEG_INFINITY), Float64(f64::NAN)),
            (Date32(-1), Date32(19_000)),
            (TimestampMicros(i64::MIN), TimestampMicros(0)),
            (Decimal128(-121, 8, 2), Decimal128(42, 8, 2)),
            (Utf8("a long out-of-line key".into()), Utf8("界".into())),
            (Binary(vec![0, 255]), Binary(vec![255, 0])),
            (
                Variant(VariantValue::int(-1)),
                Variant(VariantValue::int(9)),
            ),
        ] {
            let ty = lo.data_type();
            let keys_in = [hi.clone(), Null(ty.clone()), lo.clone(), lo, hi];
            let flat = Vector::from_scalars(&ty, &keys_in).unwrap();
            let constant = Vector::new_constant(keys_in[0].clone(), keys_in.len());
            let dictionary = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(flat.to_flat()),
                indices: goose_vector::AlignedBuffer::from_slice(&[2, 4, 1, 0, 3]),
                nulls: Some(Bitmap::from_bools(&[false, true, true, true, true])),
            });
            for mask in 0..32 {
                let values: Vec<_> = (0..5)
                    .map(|i| {
                        if mask & (1 << i) == 0 {
                            Null(DataType::Int64)
                        } else {
                            Int64(i)
                        }
                    })
                    .collect();
                let payload =
                    Value::Column(Vector::from_scalars(&DataType::Int64, &values).unwrap());
                for min in [true, false] {
                    for order in [&flat, &dictionary, &constant] {
                        let order_value = Value::Column(order.clone());
                        with_order_keys(&order_value, |keys| {
                            check_ranking(
                                keys,
                                order,
                                &values,
                                &keys_in,
                                &payload,
                                &order_value,
                                min,
                            )
                        });
                    }
                }
            }
        }
    }

    /// Ranks five rows into two groups and compares every winner with the
    /// first strictly best row in scalar order.
    fn check_ranking(
        keys: &dyn RankKeys,
        order: &Vector,
        values: &[ScalarValue],
        keys_in: &[ScalarValue],
        payload: &Value,
        order_value: &Value,
        min: bool,
    ) {
        let ty = order.data_type();
        let ids = [1, 0, 1, 0, 1];
        // Three table groups index directly; a larger table probes.
        for (gids, table_groups) in [(None, 1), (Some(&ids[..]), 3), (Some(&ids[..]), 1000)] {
            let batch = BatchRows {
                n: 5,
                gids,
                rows: &[],
            };
            let groups = gids.map(|g| {
                let mut groups = BatchGroups::with_window(5);
                assert!(groups.map(g, table_groups));
                groups
            });
            let input = ArgInput {
                column: 0,
                min,
                input_type: &DataType::Int64,
                value: payload,
                order: order_value,
                selected: None,
                share: None,
            };
            let candidates = Candidates::new(&input, batch, 0..5);
            let width = groups.as_ref().map_or(1, |g| g.width);
            let mut best = vec![None; width];
            keys.rank(&candidates, groups.as_ref(), min, &mut best);
            for (local, winner) in best.iter().enumerate() {
                let group = groups.as_ref().map_or(0, |g| g.group(local));
                let expected = (0..5)
                    .filter(|&i| gids.map_or(0, |g| g[i] as usize) == group)
                    .filter(|&i| !order.is_null(i))
                    .min_by(|&a, &b| {
                        let cmp = order.get_scalar(a).cmp(&order.get_scalar(b));
                        if min { cmp } else { cmp.reverse() }
                    });
                let found = winner.map(|(position, _)| position);
                assert_eq!(found, expected, "{ty:?} {values:?}");
                // Typed comparisons with a group's state follow scalar order.
                let Some((row, index)) = *winner else {
                    continue;
                };
                let key = order.get_scalar(row);
                assert_eq!(keys.scalar(index), key);
                for current in keys_in.iter().filter(|k| !k.is_null()) {
                    let strict = if min { key < *current } else { key > *current };
                    assert_eq!(keys.beats(index, current, min), Some(strict));
                }
            }
        }
    }

    #[test]
    fn batch_groups_keep_first_seen_order_and_bound_colliding_probes() {
        // Large valid IDs map like small ones; repeats reuse their local index.
        let ids = [u32::MAX - 1, 0, u32::MAX - 1, 7, 0, u32::MAX - 2];
        let mut groups = BatchGroups::with_window(ids.len());
        assert!(groups.map(&ids, u32::MAX as usize));
        assert!(!groups.direct);
        assert_eq!(groups.groups, [u32::MAX - 1, 0, 7, u32::MAX - 2]);
        assert_eq!(groups.local, [0, 1, 0, 2, 1, 3]);
        assert_eq!((groups.width, groups.group(3)), (4, u32::MAX as usize - 2));
        // A small table indexes its groups directly.
        let mut direct = BatchGroups::with_window(3);
        assert!(direct.map(&[2, 0, 2], 3));
        assert!(direct.direct);
        assert_eq!(direct.local, [2, 0, 2]);
        assert_eq!((direct.width, direct.group(2)), (3, 2));

        // Distinct IDs that all hash to bucket 0 of a 2,048-slot table make
        // every insert probe the whole cluster.
        let bits = 11;
        let colliding: Vec<u32> = (0..u32::MAX)
            .filter(|&gid| u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - bits) == 0)
            .take(ARG_WINDOW)
            .collect();
        assert_eq!(colliding.len(), ARG_WINDOW);
        let mut groups = BatchGroups::with_window(ARG_WINDOW);
        arg_stats::take();
        assert!(!groups.map(&colliding, usize::MAX));
        // The walk stops exactly at the budget, long before it would complete.
        let quadratic = ARG_WINDOW * (ARG_WINDOW + 1) / 2;
        let budget = ARG_WINDOW * ARG_PROBE_BUDGET;
        assert!(budget < quadratic / 64);
        assert_eq!(arg_stats::take().probes, budget as u64);
        // The next window reuses the buffers without growing them.
        let spread: Vec<u32> = (0..ARG_WINDOW as u32).map(|g| g * 7919).collect();
        assert!(groups.map(&spread, usize::MAX));
        assert_eq!(groups.groups, spread);
        let probes = arg_stats::take().probes;
        assert!(probes < 2 * ARG_WINDOW as u64, "{probes}");
        assert_eq!(groups.allocated(), BatchGroups::bytes(ARG_WINDOW));
    }

    #[test]
    fn boolean_reductions_ignore_invalid_bits_and_partial_words() {
        for len in [0, 1, 63, 64, 65, 129] {
            for offset in [0, 5] {
                for period in [1, 3, 67] {
                    let bits: Vec<_> = (0..len + offset).map(|i| i % period == 0).collect();
                    let values = Bitmap::from_bools(&bits).slice(offset, len);
                    for valid in [None, Some(false), Some(true)] {
                        let validity = valid.map(|keep| {
                            Bitmap::from_bools(&bits.iter().map(|&v| v == keep).collect::<Vec<_>>())
                                .slice(offset, len)
                        });
                        for and in [false, true] {
                            let expected = bits[offset..]
                                .iter()
                                .copied()
                                .filter(|v| valid.is_none_or(|keep| *v == keep))
                                .reduce(|a, b| if and { a && b } else { a || b });
                            assert_eq!(reduce_bools(&values, validity.as_ref(), and), expected);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn decimal_sum_and_average_share_selected_rows_and_keep_independent_partial_states() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let column = goose_ir::col_typed(None, "v", dt.clone());
        let specs = Arc::new(
            [goose_ir::avg(column.clone()), goose_ir::sum(column)]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let values = (0..2048)
            .map(|r| {
                if r % 7 == 0 || r % 5 == 0 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(i128::from(1000 - r) * 103, 15, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema, &[&values]);
        let args = arguments(&specs, &batch).unwrap();
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        let groups: Vec<u32> = rows.iter().map(|r| (r % 5) as u32).collect();
        for count in [6, 17] {
            let mut paired = ColumnarAccs::new(specs.clone());
            assert_eq!(paired.decimal_pairs, [(1, 0)]);
            let mut separate = ColumnarAccs::new(specs.clone());
            separate.decimal_pairs.clear();
            for _ in 0..count {
                paired.push_group();
                separate.push_group();
            }
            let (applied, group_counts) = update_decimal_pairs(&mut paired, &groups, &rows, &args);
            assert!(group_counts.is_none());
            assert_eq!(applied, if count == 6 { vec![true, true] } else { vec![] });
            if applied.is_empty() {
                update(&mut paired, groups.len(), Some(&groups), &rows, &args);
            }
            update(&mut separate, groups.len(), Some(&groups), &rows, &args);
            for accs in [&mut paired, &mut separate] {
                update(accs, groups.len(), Some(&groups), &[], &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let expected = separate.emit_columns(0, count, mode.clone()).unwrap();
                let actual = paired.emit_columns(0, count, mode).unwrap();
                for (a, b) in actual.iter().zip(expected) {
                    for group in 0..count {
                        assert_eq!(a.get_scalar(group), b.get_scalar(group));
                    }
                }
            }
        }
        let mut filtered = specs.as_ref().clone();
        filtered[1].filter_expr = Some(lit(true));
        assert!(decimal_pairs(&filtered).is_empty());
    }

    #[test]
    fn count_star_reuses_only_the_full_selected_group_population() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let v = goose_ir::col_typed(None, "v", dt.clone());
        let mut specs = [
            goose_ir::count_star(),
            goose_ir::avg(v.clone()),
            goose_ir::sum(v.clone()),
            goose_ir::count(v),
            goose_ir::count_star(),
        ]
        .map(|expr| AggSpec::from_expr(&expr, &schema).unwrap())
        .to_vec();
        specs[4].filter_expr = Some(lit(false));
        let specs = Arc::new(specs);
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        for (nullable, groups) in [(false, 5), (true, 5), (false, 17)] {
            let values = (0..2048)
                .map(|r| {
                    if nullable && r % 3 == 0 {
                        ScalarValue::Null(dt.clone())
                    } else {
                        ScalarValue::Decimal128(i128::from(r), 15, 2)
                    }
                })
                .collect::<Vec<_>>();
            let batch = scalar_batch(schema.clone(), &[&values]);
            let args = arguments(&specs, &batch).unwrap();
            let gids = rows.iter().map(|r| (r % groups) as u32).collect::<Vec<_>>();
            let mut actual = ColumnarAccs::new(specs.clone());
            let mut expected = ColumnarAccs::new(specs.clone());
            expected.decimal_pairs.clear();
            for _ in 0..groups {
                actual.push_group();
                expected.push_group();
            }
            for _ in 0..2 {
                update(&mut actual, rows.len(), Some(&gids), &rows, &args);
                update(&mut expected, rows.len(), Some(&gids), &rows, &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let lhs = actual.emit_columns(0, groups, mode.clone()).unwrap();
                let rhs = expected.emit_columns(0, groups, mode).unwrap();
                for (a, b) in lhs.iter().zip(rhs) {
                    for g in 0..groups {
                        assert_eq!(a.get_scalar(g), b.get_scalar(g));
                    }
                }
            }
            let (_, seen) = update_decimal_pairs(&mut actual, &gids, &rows, &args);
            if !nullable && groups == 5 {
                let expected = gids.iter().fold([0u64; 16], |mut tally, &g| {
                    tally[g as usize] += 1;
                    tally
                });
                assert_eq!(seen, Some(expected));
            } else {
                assert!(seen.is_none());
            }
        }
    }

    #[test]
    fn shared_arithmetic_operand_keeps_precision_and_filter_domain() {
        let dt = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let price = goose_ir::col_typed(None, "v", dt.clone());
        let calc = binary(price, BinaryOp::Sub, lit(1));
        let outer = binary(calc.clone(), BinaryOp::Mul, calc.clone());
        let mut specs = Arc::new(
            [calc, outer]
                .map(|e| AggSpec::from_expr(&goose_ir::sum(e), &schema).unwrap())
                .to_vec(),
        );
        let prepared = PreparedArguments::compile(&specs, false).unwrap();
        assert!(matches!(
            prepared.programs[1],
            Some(Program::Binary {
                left: Some(0),
                right: Some(0)
            })
        ));
        let values = [
            ScalarValue::Decimal128(375, 8, 2),
            ScalarValue::Null(dt.clone()),
        ];
        let column = Vector::from_scalars(&dt, &values).unwrap();
        let batch = RowVector::new(schema, vec![column]).unwrap();
        let actual = arguments_for_execution(&specs, &batch, Some(&prepared), true).unwrap();
        let reference = arguments(&specs, &batch).unwrap();
        for (a, b) in actual.iter().zip(&reference) {
            let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (a, b) else {
                panic!("ordinary arithmetic")
            };
            assert_eq!(a.data_type(), b.data_type());
            for row in 0..2 {
                assert_eq!(a.get_scalar(row), b.get_scalar(row));
            }
        }
        Arc::make_mut(&mut specs)[0].filter_expr = Some(lit(false));
        assert!(PreparedArguments::compile(&specs, false).is_none());
    }

    #[test]
    fn conditional_updates_match_case_on_dense_selected_partition_and_empty_groups() {
        for ty in [
            DataType::Int64,
            DataType::Float64,
            DataType::Decimal(18, 2),
            DataType::Decimal(38, 2),
        ] {
            let scalar = |v: i64| ScalarValue::Int64(v).cast_to(&ty).unwrap();
            let null = ScalarValue::Null(ty.clone());
            let vals = vec![
                scalar(42),
                null.clone(),
                scalar(9),
                null.clone(),
                scalar(4),
                scalar(5),
                scalar(8),
            ];
            let flags = [
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                None,
                Some(true),
                Some(false),
            ];
            let schema = Arc::new(Schema::new(vec![
                Field::new("p", DataType::Boolean, true),
                Field::new("v", ty.clone(), true),
            ]));
            let batch = scalar_batch(
                schema.clone(),
                &[
                    &flags.map(|v| {
                        v.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean)
                    }),
                    &vals,
                ],
            );
            for selection in [
                None,
                Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                    false, true, true, true, true, true, false,
                ]))),
            ] {
                let mut input = batch.clone();
                input.selection = selection;
                for else_val in [None, Some(null.clone()), Some(scalar(0))] {
                    for func in [
                        AggFunc::Count,
                        AggFunc::Sum,
                        AggFunc::Avg,
                        AggFunc::Min,
                        AggFunc::Max,
                    ] {
                        if func != AggFunc::Sum && else_val.as_ref().is_some_and(|v| !v.is_null()) {
                            continue;
                        }
                        for then in [col("v"), lit(1i64)] {
                            let case = Expr::Case {
                                operand: None,
                                when_then: vec![(col("p"), then)],
                                else_expr: else_val.clone().map(|v| Box::new(lit(v))),
                                data_type: DataType::Null,
                            };
                            let spec = AggSpec::from_expr(
                                &Expr::Aggregate {
                                    func,
                                    args: vec![case.clone()],

                                    order_by: Vec::new(),
                                    distinct: false,
                                    filter: None,
                                    data_type: DataType::Null,
                                    ignore_nulls: false,
                                    limit: None,
                                },
                                &schema,
                            )
                            .unwrap();
                            let specs = Arc::new(vec![spec]);
                            let args = arguments(&specs, &input).unwrap();
                            assert!(matches!(args[0], Argument::Filtered { .. }));
                            let baseline =
                                [Argument::Ordinary(Some(eval_expr(&case, &input).unwrap()))];
                            for global in [false, true] {
                                let mut expected = ColumnarAccs::new(specs.clone());
                                let mut actual = ColumnarAccs::new(specs.clone());
                                for _ in 0..5 {
                                    expected.push_group();
                                    actual.push_group();
                                }
                                let src = [0, 1, 2, 3, 4, 5, 6];
                                let active = src
                                    .iter()
                                    .copied()
                                    .filter(|r| {
                                        input.selection.as_ref().is_none_or(|s| s.is_selected(*r))
                                    })
                                    .collect::<Vec<_>>();
                                let gids = active
                                    .iter()
                                    .map(|r| [3, 0, 1, 2, 2, 3, 1][*r])
                                    .collect::<Vec<_>>();
                                let rows = if input.selection.is_none() {
                                    &[][..]
                                } else {
                                    &active
                                };
                                for (acc, vs) in
                                    [(&mut expected, &baseline[..]), (&mut actual, &args)]
                                {
                                    update(
                                        acc,
                                        active.len(),
                                        (!global).then_some(gids.as_slice()),
                                        rows,
                                        vs,
                                    );
                                }
                                let emit = |acc: &ColumnarAccs| {
                                    let v =
                                        &acc.emit_columns(0, 5, HashAggMode::Single).unwrap()[0];
                                    (0..5).map(|i| v.get_scalar(i)).collect::<Vec<_>>()
                                };
                                assert_eq!(
                                    emit(&actual),
                                    emit(&expected),
                                    "{case} {func:?} {ty:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn selected_predicates_skip_inactive_division_and_decimal_overflow() {
        let dt = DataType::Decimal(38, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", dt.clone(), false),
            Field::new("d", DataType::Int64, false),
        ]));
        let decimal = |v| ScalarValue::Decimal128(v, 38, 0);
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[decimal(10i128.pow(38) - 1), decimal(2)],
                &[0i64.into(), 2i64.into()],
            ],
        );
        for predicate in [
            binary(col("v"), BinaryOp::Add, lit(decimal(1))).eq(lit(decimal(3))),
            binary(lit(4i64), BinaryOp::IntDiv, col("d")).eq(lit(2i64)),
        ] {
            let expr = goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(predicate, lit(1i64))],
                else_expr: None,
                data_type: DataType::Int64,
            });
            let spec = AggSpec::from_expr(&expr, &schema).unwrap();
            let input =
                batch
                    .clone()
                    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                        false, true,
                    ])));
            let specs = vec![spec];
            let args = arguments(&specs, &input).unwrap();
            let mut acc = ColumnarAccs::new(Arc::new(specs));
            acc.push_group();
            update(&mut acc, 1, None, &[1], &args);
            assert_eq!(
                acc.emit_columns(0, 1, HashAggMode::Single).unwrap()[0].get_scalar(0),
                1i64.into()
            );
        }
    }

    #[test]
    fn conditional_arithmetic_is_lazy_on_errors_and_reuses_the_value_column() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 1i64.into(), 2i64.into()]]);
        let expr = |op| binary(col("v"), op, lit(1i64));
        for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            assert!(simple_predicate(&expr(op)));
        }
        for op in [BinaryOp::IntDiv, BinaryOp::Mod] {
            assert!(!simple_predicate(&expr(op)));
        }
        let arg = |val| {
            goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(expr(BinaryOp::Sub).eq(lit(0i64)), val)],
                else_expr: None,
                data_type: DataType::Int64,
            })
        };
        for ordinary_first in [false, true] {
            let x = binary(goose_ir::col_ref(schema.field(0)), BinaryOp::Add, lit(1i64));
            let mut sums = [arg(x.clone()), goose_ir::sum(x)];
            if ordinary_first {
                sums.swap(0, 1);
            }
            let specs = sums.map(|e| AggSpec::from_expr(&e, &schema).unwrap());
            let inputs = arguments(&specs, &batch).unwrap();
            let (
                Argument::Filtered {
                    value: Value::Column(a),
                    ..
                },
                Argument::Ordinary(Some(b)),
            ) = (
                &inputs[usize::from(ordinary_first)],
                &inputs[usize::from(!ordinary_first)],
            )
            else {
                panic!("expected shared arithmetic")
            };
            assert_eq!(a.storage_identity(), b.storage_identity());
        }
        let specs = [
            arg(col("v")),
            arg(binary(lit(2i64), BinaryOp::IntDiv, col("v"))),
            arg(col("v")),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>();
        let inputs = arguments(&specs, &batch).unwrap();
        let (
            Argument::Filtered {
                value: Value::Column(a),
                ..
            },
            Argument::Filtered {
                value: Value::Column(b),
                ..
            },
        ) = (&inputs[0], &inputs[2])
        else {
            panic!()
        };
        assert_eq!(a.storage_identity(), b.storage_identity());
        let Argument::Filtered {
            value: Value::Compact { vector, .. },
            ..
        } = &inputs[1]
        else {
            panic!()
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(vector.get_scalar(0), 2i64.into());
    }
}

mod mask_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_exec::test_utils::operators::hash_agg::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::filtered::*;
    use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
    use goose_exec::test_utils::operators::hash_agg::slot::ColumnarAccs;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::sum;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use crate::unit::operators::scalar_batch;
    #[test]
    fn conditional_sums_share_one_payload_and_keep_sparse_group_ids() {
        let dt = DataType::Decimal(10, 2);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("v", dt.clone(), true),
        ]));
        let names: Vec<ScalarValue> = ["red", "green", "blue", "green", "unlisted", "red"]
            .into_iter()
            .map(Into::into)
            .collect();
        let vals = (0..6)
            .map(|n| {
                if n == 5 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(n + 1, 10, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema.clone(), &[&names, &vals]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = Arc::new(
            ["red", "green", "blue"]
                .map(|k| {
                    AggSpec::from_expr(
                        &sum(Expr::Case {
                            operand: None,
                            when_then: vec![(col("s").eq(lit(k)), col("v"))],
                            else_expr: None,
                            data_type: dt.clone(),
                        }),
                        &schema,
                    )
                    .unwrap()
                })
                .to_vec(),
        );

        let routed = arguments(&specs, &batch).unwrap();
        assert!(matches!(routed[0], Argument::Filtered { .. }));
        let ordinary = specs
            .iter()
            .map(|s| {
                Argument::Ordinary(Some(
                    eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                ))
            })
            .collect::<Vec<_>>();
        let run = |args: &[Argument]| {
            let mut acc = ColumnarAccs::new(specs.clone());
            for _ in 0..3 {
                acc.push_group();
            }
            update(&mut acc, 3, Some(&[1, 0, 1]), &[0, 3, 5], args);
            update(&mut acc, 2, Some(&[2, 2]), &[2, 4], args);
            acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
        };
        let scalars = |cols: Vec<Vector>| -> Vec<Vec<ScalarValue>> {
            cols.into_iter()
                .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                .collect()
        };
        assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
    }
    #[test]
    fn equality_masks_respect_selection_nulls_and_duplicate_consumers() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let values = vec![
            "x".into(),
            "y".into(),
            "z".into(),
            ScalarValue::Null(DataType::Utf8),
            "y".into(),
            "other".into(),
        ];
        let batch = scalar_batch(schema.clone(), &[&values]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = ["x", "y", "z", "y"].map(|k| {
            AggSpec::from_expr(
                &sum(Expr::Case {
                    operand: None,
                    when_then: vec![(lit(k).eq(col("s")), lit(1i64))],
                    else_expr: None,
                    data_type: DataType::Int64,
                }),
                &schema,
            )
            .unwrap()
        });

        let args = arguments(&specs, &batch).unwrap();
        for (arg, want) in args.iter().zip([0, 4, 2, 4]) {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            assert_eq!(selected.iter_selected().collect::<Vec<_>>(), vec![want]);
        }
    }

    #[test]
    fn int_ranges_share_expression_and_match_ordinary_case() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
        ]));
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Int32(110),
            ScalarValue::Int32(180),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Int32(30),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold]);
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(60i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(90i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(90i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(120i32)),
            ),
            binary(diff, BinaryOp::Gt, lit(120i32)),
        ];
        for else_zero in [true, false] {
            let specs = Arc::new(
                preds
                    .iter()
                    .map(|p| AggSpec::from_expr(&mk_case(p.clone(), else_zero), &schema).unwrap())
                    .collect::<Vec<_>>(),
            );

            let routed = arguments(&specs, &batch).unwrap();
            assert!(matches!(routed[0], Argument::Filtered { .. }));
            let ordinary = specs
                .iter()
                .map(|s| {
                    Argument::Ordinary(Some(
                        eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                    ))
                })
                .collect::<Vec<_>>();
            for global in [false, true] {
                let run = |args: &[Argument]| {
                    let mut acc = ColumnarAccs::new(specs.clone());
                    for _ in 0..3 {
                        acc.push_group();
                    }
                    let gids = [0u32, 0, 1, 1, 0, 2, 0];
                    update(&mut acc, 7, (!global).then_some(&gids), &[], args);
                    acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
                };
                let scalars = |cols: Vec<Vector>| -> Vec<Vec<ScalarValue>> {
                    cols.into_iter()
                        .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                        .collect()
                };
                assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
            }
        }
    }

    #[test]
    fn filtered_batch_int_ranges_skip_inactive_overflow_and_handle_empty_buckets() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
            Field::new("denom", DataType::Int32, true),
        ]));
        // Row 1 is INACTIVE and would overflow `i32::MIN - 1` if evaluated outside
        // `batch.selection`. Row 3 has `denom = 0` (active), guarded by `denom != 0`.
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Null(DataType::Int32),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let denom = [
            ScalarValue::Int32(2),
            ScalarValue::Int32(0),
            ScalarValue::Int32(5),
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold, &denom]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true, true])),
        );
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            // Empty bucket (0 hits) with `ELSE 0` must still mark `has_val = 1`.
            binary(diff, BinaryOp::Gt, lit(120i32)),
            // Guarded division on active rows must NOT cache or fail on row 3 (`denom = 0`).
            binary(
                binary(col("denom"), BinaryOp::NotEq, lit(0i32)),
                BinaryOp::And,
                binary(
                    binary(lit(10i32), BinaryOp::IntDiv, col("denom")),
                    BinaryOp::GtEq,
                    lit(2i32),
                ),
            ),
        ];
        let specs = Arc::new(
            preds
                .iter()
                .map(|p| AggSpec::from_expr(&mk_case(p.clone(), true), &schema).unwrap())
                .collect::<Vec<_>>(),
        );
        let routed = arguments(&specs, &batch).unwrap();
        assert!(
            routed
                .iter()
                .all(|a| matches!(a, Argument::Filtered { .. }))
        );
        let active_rows = [0usize, 2, 3, 4];
        let gids = [0u32, 0, 1, 2];
        let mut acc = ColumnarAccs::new(specs.clone());
        for _ in 0..3 {
            acc.push_group();
        }
        update(
            &mut acc,
            active_rows.len(),
            Some(&gids),
            &active_rows,
            &routed,
        );
        let got: Vec<Vec<ScalarValue>> = acc
            .emit_columns(0, 3, HashAggMode::Single)
            .unwrap()
            .into_iter()
            .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
            .collect();
        // Bucket 0 (<=30): row 0 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 1 (31..60): row 2 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 2 (>120, empty): all groups = 0 (not NULL!)
        // Bucket 3 (denom != 0 AND 10/denom >= 2): row 0 (10/2=5), row 2 (10/5=2), row 4 (10/1=10)
        //   -> group 0 = 2, group 1 = 0, group 2 = 1
        assert_eq!(
            got,
            vec![
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![0i64.into(), 0i64.into(), 0i64.into()],
                vec![2i64.into(), 0i64.into(), 1i64.into()],
            ]
        );
    }
}
