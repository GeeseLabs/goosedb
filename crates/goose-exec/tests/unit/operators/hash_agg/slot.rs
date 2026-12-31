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

mod slot_tests {
    use std::sync::Arc;

    use goose_exec::test_utils::operators::hash_agg::slot::AggSlot;
    use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
    use goose_exec::test_utils::operators::hash_agg::slot::ColumnarAccs;
    use goose_exec::test_utils::operators::hash_agg::slot::HashAggMode;
    use goose_exec::test_utils::operators::hash_agg::slot::TypedAccCol;
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Vector;

    #[test]
    fn distinct_percentile_keeps_configuration_out_of_order_keys() {
        use goose_exec::test_utils::operators::hash_agg::filtered;
        use goose_exec::test_utils::operators::hash_agg::filtered::Value;

        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        let v = goose_ir::col_ref(&schema.fields[0]);
        let q = ScalarValue::Float64(0.5);
        let expr = Expr::Aggregate {
            func: AggFunc::PercentileDisc,
            args: vec![v.clone(), Expr::Literal(q.clone())],
            distinct: true,
            filter: None,
            order_by: vec![goose_ir::SortExpr::new(v, true, false)],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let spec = AggSpec::from_expr(&expr, &schema).unwrap();
        let mut accs = ColumnarAccs::new(Arc::new(vec![spec]));
        accs.push_group();
        let value = ScalarValue::Int64(42);
        let arg = filtered::Argument::Extended {
            selected: None,
            value: Value::Literal(value.clone()),
            extra: Some(Value::Literal(q)),
            order_keys: vec![Value::Literal(value.clone())],
        };
        filtered::update(&mut accs, 2, None, &[], &[arg]);
        let TypedAccCol::Fallback(slots) = &accs.cols[0] else {
            panic!()
        };
        let AggSlot::DistinctRows { seen, .. } = &slots[0] else {
            panic!()
        };
        assert!(seen.contains(&vec![value.clone(), value].into_boxed_slice()));
    }

    #[test]
    fn centered_moment_reservations_match_owned_slots() {
        // Non-distinct integer centered stddev uses columnar flat arrays (no Box<ExtendedAgg>).
        let int_schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let expr_int = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![goose_ir::col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
            ignore_nulls: false,
            limit: None,
        };
        let spec_int = AggSpec::from_expr(&expr_int, &int_schema).unwrap();
        let mut col_int = TypedAccCol::new(&spec_int);
        for g in 0..5 {
            col_int.push_default(&spec_int);
            for n in 0..g {
                col_int.add_scalar_at(g, &ScalarValue::Int64(n as i64));
            }
        }
        let TypedAccCol::Numeric(col) = &col_int else {
            unreachable!("integer centered stddev should use columnar NumericAcc")
        };
        assert_eq!(
            col_int.approx_memory_bytes(&spec_int),
            col.approx_memory_bytes()
        );
        assert!(col.approx_memory_bytes() >= 5 * 32);

        // Distinct integer and Decimal centered stddev keep Fallback(AggSlot) accounting.
        for (dt, distinct, is_decimal) in [
            (DataType::Int64, true, false),
            (DataType::Decimal(20, 0), false, true),
        ] {
            let schema = Schema::new(vec![Field::new("v", dt, true)]);
            let expr = Expr::Aggregate {
                func: AggFunc::StddevSampCentered,
                args: vec![goose_ir::col("v")],
                distinct,
                filter: None,
                order_by: vec![],
                data_type: DataType::Float64,
                ignore_nulls: false,
                limit: None,
            };
            let spec = AggSpec::from_expr(&expr, &schema).unwrap();
            let mut col = TypedAccCol::new(&spec);
            for g in 0..5 {
                col.push_default(&spec);
                for n in 0..g {
                    let sv = if is_decimal {
                        ScalarValue::Decimal128(n as i128, 20, 0)
                    } else {
                        ScalarValue::Int64(n as i64)
                    };
                    col.add_scalar_at(g, &sv);
                }
            }
            let TypedAccCol::Fallback(slots) = &col else {
                unreachable!()
            };
            let expected = slots.capacity() * size_of::<AggSlot>()
                + slots
                    .iter()
                    .map(AggSlot::approx_memory_bytes)
                    .sum::<usize>();
            assert_eq!(col.approx_memory_bytes(&spec), expected);
        }
    }

    #[test]
    fn decimal_totals_survive_every_merge_order() {
        let ty = DataType::Decimal(38, 0);
        let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
        let max = 10i128.pow(38) - 1;
        for expr in [
            goose_ir::sum(goose_ir::col("v")),
            goose_ir::avg(goose_ir::col("v")),
        ] {
            let mut spec = AggSpec::from_expr(&expr, &schema).unwrap();
            for distinct in [false, true] {
                spec.distinct = distinct;
                for sign in [1, -1] {
                    let values = [sign * max, sign * (max - 1), -sign * max];
                    let parts = values.map(|v| {
                        let mut slot = AggSlot::new(&spec);
                        slot.add_scalar(&ScalarValue::Decimal128(v, 38, 0));
                        slot
                    });
                    for order in [
                        [0, 1, 2],
                        [0, 2, 1],
                        [1, 0, 2],
                        [1, 2, 0],
                        [2, 0, 1],
                        [2, 1, 0],
                    ] {
                        let mut total = AggSlot::new(&spec);
                        for index in order {
                            total.merge(&parts[index]);
                        }
                        let expected = match spec.func {
                            AggFunc::Sum => ScalarValue::Decimal128(values[1], 38, 0),
                            AggFunc::Avg => ScalarValue::Float64(values[1] as f64 / 3.0),
                            _ => unreachable!(),
                        };
                        assert_eq!(total.finalize(&spec.output_type).unwrap(), expected);
                    }
                    if spec.func == AggFunc::Sum {
                        for order in [[0, 1], [1, 0]] {
                            let mut total = AggSlot::new(&spec);
                            for index in order {
                                total.merge(&parts[index]);
                            }
                            assert_eq!(
                                total.finalize(&ty).unwrap_err().code,
                                goose_ir::ErrorCode::Overflow
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn signed_sum_checks_emission_after_combining_wide_accumulators() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let spec = AggSpec::from_expr(&goose_ir::sum(goose_ir::col("v")), &schema).unwrap();
        let max = ScalarValue::Int64(i64::MAX);
        let plus = ScalarValue::Int64(5);
        let minus = ScalarValue::Int64(-5);

        let mut scalar = AggSlot::new(&spec);
        let mut cancelling = AggSlot::new(&spec);
        scalar.add_scalar(&max);
        scalar.add_scalar(&plus);
        assert_eq!(
            scalar.finalize(&DataType::Int64).unwrap_err().code,
            goose_ir::ErrorCode::Overflow
        );
        cancelling.add_scalar(&minus);
        scalar.merge(&cancelling);
        assert_eq!(scalar.finalize(&DataType::Int64).unwrap(), max);

        let specs = Arc::new(vec![spec]);
        let partial = |values: &[ScalarValue], groups: &[u32], count| {
            let mut accs = ColumnarAccs::new(Arc::clone(&specs));
            for _ in 0..count {
                accs.push_group();
            }
            let values = Vector::from_scalars(&DataType::Int64, values).unwrap();
            accs.cols[0].update_grouped(&specs[0], groups, &[], Some(&values));
            accs
        };
        let min = ScalarValue::Int64(i64::MIN);
        let null = ScalarValue::Null(DataType::Int64);
        let states = partial(
            &[
                max.clone(),
                ScalarValue::Int64(5),
                min.clone(),
                ScalarValue::Int64(-5),
            ],
            &[0, 0, 1, 1],
            3,
        );
        let cancel = partial(&[ScalarValue::Int64(-5), ScalarValue::Int64(5)], &[0, 1], 2)
            .emit_columns(0, 2, HashAggMode::Partial)
            .unwrap();
        assert_eq!(
            states
                .emit_columns(0, 3, HashAggMode::Single)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
        let encoded = states.emit_columns(0, 3, HashAggMode::Partial).unwrap();
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0].get_scalar(0), ScalarValue::Int64(i64::MIN + 4));
        assert_eq!(encoded[1].get_scalar(0), ScalarValue::Int64(0));
        assert_eq!(encoded[0].get_scalar(1), ScalarValue::Int64(i64::MAX - 4));
        assert_eq!(encoded[1].get_scalar(1), ScalarValue::Int64(-1));
        assert_eq!(encoded[0].get_scalar(2), null);
        assert_eq!(encoded[1].get_scalar(2), null);

        let mut dst = ColumnarAccs::new(Arc::clone(&specs));
        for _ in 0..3 {
            dst.push_group();
        }
        dst.merge_partials(&[0, 1, 2], &[], &encoded).unwrap();
        for group in 0..2 {
            assert_eq!(
                dst.emit_columns(group, 1, HashAggMode::Final)
                    .unwrap_err()
                    .code,
                goose_ir::ErrorCode::Overflow
            );
        }
        dst.merge_partials(&[0, 1], &[], &cancel).unwrap();
        let output = dst.emit_columns(0, 3, HashAggMode::Final).unwrap();
        assert_eq!(output[0].get_scalar(0), max);
        assert_eq!(output[0].get_scalar(1), min);
        assert_eq!(output[0].get_scalar(2), null);
    }

    #[test]
    fn merge_partials_selects_rows_across_count_and_wide_sum_states() {
        use ScalarValue::Int64;

        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let specs = [
            goose_ir::count_star(),
            goose_ir::sum(goose_ir::col("v")),
            goose_ir::count(goose_ir::col("v")),
        ]
        .map(|expr| AggSpec::from_expr(&expr, &schema).unwrap());
        let mut accs = ColumnarAccs::new(Arc::new(Vec::from(specs)));
        accs.push_group();
        accs.push_group();

        // The two wide sums cancel across the low-word carry. Skip the corrupt row.
        let null = ScalarValue::Null(DataType::Int64);
        let flat = |values: &[ScalarValue]| Vector::from_scalars(&DataType::Int64, values).unwrap();
        let columns = [
            Vector::new_constant(Int64(3), 4),
            flat(&[Int64(-1), Int64(1), Int64(1), null.clone()]),
            flat(&[Int64(0), null.clone(), Int64(-1), null.clone()]),
            flat(&[Int64(3), Int64(-1), Int64(2), null.clone()]),
        ];
        accs.merge_partials(&[1, 0, 1], &[2, 3, 0], &columns)
            .unwrap();
        let out = accs.emit_columns(0, 2, HashAggMode::Final).unwrap();
        for (row, expected) in [[Int64(3), null, Int64(0)], [Int64(6), Int64(0), Int64(5)]]
            .into_iter()
            .enumerate()
        {
            for (i, value) in expected.into_iter().enumerate() {
                assert_eq!(out[i].get_scalar(row), value);
            }
        }
    }

    #[test]
    fn merge_partials_rejects_negative_counts_and_overflow() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let count = goose_ir::count_star();
        let sum = goose_ir::sum(goose_ir::col("v"));
        let pair = |a, b| {
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(a), ScalarValue::Int64(b)],
            )
            .unwrap()
        };
        let merge = |expr: &Expr, columns: &[Vector]| {
            let specs = Arc::new(vec![AggSpec::from_expr(expr, &schema).unwrap()]);
            let empty = || {
                let mut accs = ColumnarAccs::new(specs.clone());
                accs.push_group();
                accs
            };
            let gids = [0, 0, 0];
            let rows = [0, 1, 0];
            let error = empty().merge_partials(&gids, &rows, columns).unwrap_err();
            if error.code == goose_ir::ErrorCode::Overflow {
                // Each source row fits on its own. Combining them must fail
                // at the same aggregate even without a serialization boundary.
                let mut src = empty();
                src.push_group();
                src.merge_partials(&[0, 1], &[], columns).unwrap();
                let resident = empty().merge_resident(&gids, &rows, &src, 0).unwrap_err();
                assert_eq!(resident.code, error.code);
                assert_eq!(resident.message, error.message);
            }
            error
        };
        let err = merge(&count, &[pair(0, -1)]);
        assert!(err.message.contains("Negative partial aggregate count"));
        assert_eq!(
            merge(&count, &[pair(i64::MAX, 1)]).code,
            goose_ir::ErrorCode::Overflow
        );
        assert_eq!(
            merge(&sum, &[pair(-1, 1), pair(i64::MAX, 0)]).code,
            goose_ir::ErrorCode::Overflow
        );

        let int_avg = goose_ir::avg(goose_ir::col("v"));
        let float_avg = goose_ir::avg(goose_ir::lit(ScalarValue::Float64(1.0)));
        let constant = || Vector::new_constant(ScalarValue::Float64(1.0), 2);
        let err = merge(&float_avg, &[constant(), pair(1, -1)]);
        assert!(err.message.contains("Negative partial aggregate count"));
        assert_eq!(
            merge(&int_avg, &[pair(-1, 1), pair(i64::MAX, 0), pair(1, 1)]).code,
            goose_ir::ErrorCode::Overflow
        );
        // Two maximal counts still fit in the unsigned AVG denominator.
        assert_eq!(
            merge(&float_avg, &[constant(), pair(i64::MAX, i64::MAX)]).code,
            goose_ir::ErrorCode::Overflow
        );
    }

    #[test]
    fn signed_sum_emits_its_declared_width() {
        let spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("v")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Int32,
            output_type: DataType::Int32,
            wide_decimal_sum: false,
            distinct: false,
            ignore_nulls: false,
            limit: None,
            name: "s".into(),
        };
        let mut slot = AggSlot::new(&spec);
        slot.add_scalar(&ScalarValue::Int32(7));
        slot.add_scalar(&ScalarValue::Int32(-2));
        assert_eq!(
            slot.finalize(&DataType::Int32).unwrap(),
            ScalarValue::Int32(5)
        );
        slot.add_scalar(&ScalarValue::Int32(i32::MAX));
        assert_eq!(
            slot.finalize(&DataType::Int32).unwrap_err().code,
            goose_ir::ErrorCode::Overflow
        );
        let col = TypedAccCol::SumI64 {
            sums: vec![5, 0, i128::from(i32::MAX) + 1],
            has_val: vec![1, 0, 1],
        };
        let out = col.emit_slice(0, 2, &spec, HashAggMode::Single).unwrap();
        assert_eq!(out[0].data_type(), DataType::Int32);
        assert_eq!(out[0].get_scalar(0), ScalarValue::Int32(5));
        assert_eq!(out[0].get_scalar(1), ScalarValue::Null(DataType::Int32));
        assert_eq!(
            col.emit_slice(2, 1, &spec, HashAggMode::Single)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
    }

    #[test]
    fn packed_integer_partials_compact_only_uniform_valid_slices() {
        use ScalarValue::Int64;
        use goose_exec::test_utils::primitives::lane_ir::Reg;
        use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
        use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
        use goose_exec::test_utils::primitives::scatter_agg::fixed_accumulators;
        use goose_exec::test_utils::primitives::scatter_agg::scatter_agg;

        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let v = goose_ir::col_ref(schema.field(0));
        let specs = [
            goose_ir::count(v.clone()),
            goose_ir::sum(v.clone()),
            goose_ir::avg(v),
        ]
        .map(|expr| AggSpec::from_expr(&expr, &schema).unwrap());
        let specs = Arc::new(Vec::from(specs));
        let mut packed = fixed_accumulators(&specs, 4);
        let mut values = [0; TILE_LANES];
        values[..6].copy_from_slice(&[7i64, -3, -5, -6, 0, 99].map(|v| v as u64));
        let regs = TileRegisterFile {
            lo: vec![values],
            hi: vec![[0; TILE_LANES]],
            valid: vec![0b01_1111],
        };
        scatter_agg(
            &mut packed,
            &[Some(Reg(0)); 3],
            &regs,
            &[0, 1, 2, 3, 4, 5],
            &[0, 1, 1, 2, 2, 3],
        );
        for (start, expected_count, expected_sum, expected_avg) in
            [(0, 3, -1, -1.0 / 3.0), (1, 4, -14, -3.5), (2, 2, -6, -3.0)]
        {
            let partials = packed.emit_columns(start, 2, HashAggMode::Partial).unwrap();
            // Both counts and the two high words can be shared only in the middle pair.
            for i in [0, 2, 4, 5] {
                assert_eq!(matches!(&partials[i], Vector::Constant(_)), start == 1);
            }
            let mut dst = ColumnarAccs::new(specs.clone());
            dst.push_group();
            dst.merge_partials(&[0, 0], &[], &partials).unwrap();
            let out = dst.emit_columns(0, 1, HashAggMode::Final).unwrap();
            assert_eq!(out[0].get_scalar(0), Int64(expected_count));
            assert_eq!(out[1].get_scalar(0), Int64(expected_sum));
            assert_eq!(out[2].get_scalar(0), ScalarValue::Float64(expected_avg));
        }
    }

    #[test]
    fn signed_sum_partial_emits_constant_high_and_validates_null_consistency() {
        let spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("v")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Int64,
            output_type: DataType::Int64,
            wide_decimal_sum: false,
            distinct: false,
            ignore_nulls: false,
            limit: None,
            name: "s".into(),
        };
        let col = TypedAccCol::SumI64 {
            sums: vec![10, 20, 30],
            has_val: vec![1, 1, 1],
        };
        let partial = col.emit_slice(0, 3, &spec, HashAggMode::Partial).unwrap();
        assert!(matches!(
            &partial[1],
            Vector::Constant(c) if *c.value() == ScalarValue::Int64(0) && c.len == 3
        ));
        let mut dst = ColumnarAccs::new(Arc::new(vec![spec.clone()]));
        for _ in 0..3 {
            dst.push_group();
        }
        dst.merge_partials(&[0, 1, 2], &[], &partial).unwrap();
        let out = dst.emit_columns(0, 3, HashAggMode::Final).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Int64(10));
        assert_eq!(out[0].get_scalar(2), ScalarValue::Int64(30));

        // Inconsistent validity (nullable low with non-null constant high) must error.
        let bad_low = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Null(DataType::Int64), ScalarValue::Int64(1)],
        )
        .unwrap();
        let const_high = Vector::new_constant(ScalarValue::Int64(0), 2);
        let err = dst
            .merge_partials(&[0, 1], &[], &[bad_low, const_high])
            .unwrap_err();
        assert!(
            err.message
                .contains("Inconsistent signed SUM partial validity")
        );
    }

    #[test]
    fn finalize_partial_column_fast_paths_handle_constant_high_and_count() {
        let dec_spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("v")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Decimal(18, 2),
            output_type: DataType::Decimal(38, 2),
            wide_decimal_sum: true,
            distinct: false,
            ignore_nulls: false,
            limit: None,
            name: "s".into(),
        };
        let low = Vector::from_scalars(
            &DataType::Decimal(38, 2),
            &[
                ScalarValue::Decimal128(100, 38, 2),
                ScalarValue::Decimal128(-250, 38, 2),
                ScalarValue::Decimal128(500, 38, 2),
            ],
        )
        .unwrap();
        let zero_hi = Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 3);
        let const_one = Vector::new_constant(ScalarValue::Int64(1), 3);
        let const_zero = Vector::new_constant(ScalarValue::Int64(0), 3);
        let flat_counts = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(2),
                ScalarValue::Int64(0),
                ScalarValue::Int64(1),
            ],
        )
        .unwrap();

        // Constant count >= 1 and constant zero high limb reuse `low` zero-copy.
        let reused = dec_spec
            .finalize_partial_column(&[const_one.clone(), low.clone(), zero_hi.clone()])
            .unwrap();
        assert_eq!(reused.storage_identity(), low.storage_identity());

        // Constant count == 0 produces all nulls of the output type.
        let all_null = dec_spec
            .finalize_partial_column(&[const_zero, low.clone(), zero_hi.clone()])
            .unwrap();
        for i in 0..3 {
            assert_eq!(
                all_null.get_scalar(i),
                ScalarValue::Null(DataType::Decimal(38, 2))
            );
        }

        // Flat count with zero entries attaches the exact validity bitmap while reusing `low`.
        let mixed = dec_spec
            .finalize_partial_column(&[flat_counts, low.clone(), zero_hi.clone()])
            .unwrap();
        assert_eq!(mixed.get_scalar(0), ScalarValue::Decimal128(100, 38, 2));
        assert_eq!(
            mixed.get_scalar(1),
            ScalarValue::Null(DataType::Decimal(38, 2))
        );
        assert_eq!(mixed.get_scalar(2), ScalarValue::Decimal128(500, 38, 2));

        // Overflow in low limb must still be rejected even on constant zero high limb.
        let overflow_low = Vector::from_scalars(
            &DataType::Decimal(38, 2),
            &[ScalarValue::Decimal128(i128::MIN, 38, 2)],
        )
        .unwrap();
        let err = dec_spec
            .finalize_partial_column(&[
                Vector::new_constant(ScalarValue::Int64(1), 1),
                overflow_low,
                Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 1),
            ])
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Overflow);

        // Signed SUM fast path reuses flat low zero-copy for matching constant high limb (0 or -1)
        // and still rejects sign-mismatch overflows.
        let i64_spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("v")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Int64,
            output_type: DataType::Int64,
            wide_decimal_sum: false,
            distinct: false,
            ignore_nulls: false,
            limit: None,
            name: "si".into(),
        };
        let pos_low = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
        )
        .unwrap();
        let hi0 = Vector::new_constant(ScalarValue::Int64(0), 2);
        let hi_neg1 = Vector::new_constant(ScalarValue::Int64(-1), 2);
        let reused_pos = i64_spec
            .finalize_partial_column(&[pos_low.clone(), hi0.clone()])
            .unwrap();
        assert_eq!(reused_pos.storage_identity(), pos_low.storage_identity());

        let neg_low = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(-10), ScalarValue::Int64(-20)],
        )
        .unwrap();
        let reused_neg = i64_spec
            .finalize_partial_column(&[neg_low.clone(), hi_neg1])
            .unwrap();
        assert_eq!(reused_neg.storage_identity(), neg_low.storage_identity());

        let overflow_signed = i64_spec
            .finalize_partial_column(&[neg_low, hi0])
            .unwrap_err();
        assert_eq!(overflow_signed.code, goose_ir::ErrorCode::Overflow);
    }
}

mod scalar_tests {
    use goose_exec::test_utils::operators::hash_agg::numeric::WideDecimal;
    use goose_exec::test_utils::operators::hash_agg::slot::scalar::*;

    #[test]
    fn integer_average_keeps_the_exact_sum_before_division() {
        let mut avg = DecimalAverage {
            total: WideDecimal::default(),
            count: 0,
            scale: 0,
        };
        for _ in 0..20 {
            avg.add(i128::from(i64::MAX));
        }
        assert_eq!(avg.total.sum().unwrap(), 184_467_440_737_095_516_140);
        for _ in 0..20 {
            avg.add(i128::from(i64::MIN));
        }
        assert_eq!(avg.total.sum().unwrap(), -20);
        assert_eq!(avg.value(), Some(-0.5));
    }
}

mod typed_tests {
    use std::sync::atomic::Ordering;

    use goose_exec::test_utils::operators::hash_agg::slot::AggSlot;
    use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
    use goose_exec::test_utils::operators::hash_agg::slot::scalar_heap_bytes;
    use goose_exec::test_utils::operators::hash_agg::slot::typed::*;
    use goose_ir::AggFunc;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    fn spec(func: AggFunc, distinct: bool) -> AggSpec {
        let schema = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);
        let expr = Expr::Aggregate {
            func,
            args: vec![goose_ir::col("v")],
            distinct,
            filter: None,
            order_by: vec![],
            data_type: DataType::Utf8,
            ignore_nulls: false,
            limit: None,
        };
        AggSpec::from_expr(&expr, &schema).unwrap()
    }

    fn text(group: usize, round: usize) -> ScalarValue {
        ScalarValue::Utf8("x".repeat(1 + (group * 7 + round * 13) % 97))
    }

    #[test]
    fn variable_width_states_account_their_heap_without_walking_groups() {
        let groups = 10_000;
        for spec in [spec(AggFunc::Min, false), spec(AggFunc::Max, true)] {
            let mut col = TypedAccCol::new(&spec);
            for group in 0..groups {
                col.push_default(&spec);
                col.add_scalar_at(group, &text(group, 0));
            }
            let mut other = TypedAccCol::new(&spec);
            for group in 0..groups {
                other.push_default(&spec);
                other.add_scalar_at(group, &text(group, 1));
            }
            for group in 0..groups {
                col.add_scalar_at(group, &text(group, 2));
                col.merge_entry_from(group, &other, group);
            }
            let walked = match &col {
                TypedAccCol::ViewExtrema(col) => col
                    .values
                    .iter()
                    .map(scalar_heap_bytes)
                    .sum::<usize>()
                    .saturating_add(col.values.capacity() * size_of::<ScalarValue>()),
                TypedAccCol::Fallback(slots) => slots
                    .iter()
                    .map(AggSlot::approx_memory_bytes)
                    .sum::<usize>()
                    .saturating_add(slots.capacity() * size_of::<AggSlot>()),
                _ => unreachable!("variable-width state"),
            };
            assert_eq!(col.approx_memory_bytes(&spec), walked);
            // The tracked totals do not read the groups.
            if let TypedAccCol::Fallback(slots) = &col {
                assert!(!slots.recount.load(Ordering::Relaxed));
            }
        }

        // Writes outside the column's own updates force one recount.
        let spec = spec(AggFunc::Max, true);
        let mut col = TypedAccCol::new(&spec);
        col.push_default(&spec);
        let before = col.approx_memory_bytes(&spec);
        let TypedAccCol::Fallback(slots) = &mut col else {
            unreachable!()
        };
        slots[0].add_scalar(&ScalarValue::Utf8("y".repeat(4096)));
        let after = col.approx_memory_bytes(&spec);
        assert!(after >= before + 4096, "{before} -> {after}");
        let TypedAccCol::Fallback(slots) = &col else {
            unreachable!()
        };
        assert!(!slots.recount.load(Ordering::Relaxed));
    }
}

mod update_tests {
    use goose_exec::test_utils::operators::hash_agg::slot::update::*;
    use goose_vector::Bitmap;

    #[test]
    fn narrow_sum_preserves_extreme_values_and_selected_nulls() {
        let values = [i32::MAX, i32::MAX, i32::MIN];
        let mut sum = i128::from(i64::MAX);
        let mut present = 0;
        update_narrow_sum(&mut sum, &mut present, &values, None, &[]);
        assert_eq!(sum, i128::from(i64::MAX) + i128::from(i32::MAX) - 1);
        assert_eq!(present, 1);
        let valid = Bitmap::from_bools(&[true, false, true]);
        let mut selected = 0;
        present = 0;
        update_narrow_sum(&mut selected, &mut present, &values, Some(&valid), &[1]);
        assert_eq!((selected, present), (0, 0));
        update_narrow_sum(&mut selected, &mut present, &values, Some(&valid), &[1, 2]);
        assert_eq!((selected, present), (i128::from(i32::MIN), 1));
    }
}
