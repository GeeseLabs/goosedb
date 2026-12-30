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

use std::cmp::Ordering;
use std::sync::Arc;

use goose_exec::test_utils::operators::window::frames::*;
use goose_ir::DataType;
use goose_ir::FrameBound as Bound;
use goose_ir::RangeOffset;
use goose_ir::ScalarValue;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::types::OrderedF64;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn numeric_range_compares_extreme_keys_without_wrapping() {
    use goose_ir::ScalarValue::*;
    let span = RangeOffset::Exact(u64::MAX.into(), 0);
    for (lo, hi) in [
        (Int64(i64::MIN), Int64(i64::MAX)),
        (UInt64(0), UInt64(u64::MAX)),
    ] {
        assert!(compare_offset(&lo, &hi, span, true).is_eq());
        assert!(compare_offset(&hi, &lo, span, false).is_eq());
    }
    let n = 10i128.pow(38) - 1;
    let lo = Decimal128(-n, 38, 2);
    let hi = Decimal128(n, 38, 2);
    assert!(compare_offset(&lo, &hi, RangeOffset::Exact(n, 2), true).is_lt());
    assert!(compare_offset(&lo, &hi, RangeOffset::Exact(n, 1), true).is_gt());
    for f in [f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
        assert!(compare_offset(&Float64(f), &Float64(f), span, true).is_eq());
    }
    assert!(
        compare_offset(
            &Float32(-0.0),
            &Float32(0.0),
            RangeOffset::Exact(0, 0),
            false
        )
        .is_eq()
    );
}

#[test]
fn range_scaling_handles_the_full_scale_and_month_domains() {
    use goose_ir::ScalarValue::*;
    for scale in [i8::MIN, -1, 0, 39, i8::MAX] {
        let x = Decimal128(1, 38, scale);
        let zero = Decimal128(0, 38, scale);
        let expected = 0.cmp(&scale);
        assert_eq!(
            compare_offset(&x, &zero, RangeOffset::Exact(1, 0), false),
            expected
        );
        assert_eq!(
            compare_offset(&x, &zero, RangeOffset::Float(OrderedF64(1.0)), false),
            expected
        );
        assert_eq!(
            compare_float_difference(1.0, 0.0, 1, scale),
            expected.reverse()
        );
        assert!(compare_float_difference(f64::MAX, -f64::MAX, u128::MAX, scale).is_gt());
        assert!(compare_offset(&x, &zero, RangeOffset::Exact(0, i8::MIN), false).is_gt());
    }
    for months in [i64::from(i32::MIN), i64::MIN] {
        let offset = RangeOffset::Interval { months, micros: 0 };
        assert!(compare_offset(&Date32(0), &Date32(0), offset, true).is_lt());
    }
}

#[test]
fn numeric_range_preserves_binary_extremes_and_cancellation() {
    let tiny = f64::from_bits(1);
    assert!(compare_float_difference(tiny, 0.0, 0, 38).is_gt());
    assert!(compare_float_difference(tiny, 0.0, 1, 38).is_lt());
    assert!(compare_float_difference(1.0, tiny, 1, 0).is_lt());
    assert!(compare_float_difference(1.0, -tiny, 1, 0).is_gt());
    assert!(compare_float_difference(f64::MAX, -f64::MAX, u128::MAX, 38).is_gt());
    assert!(compare_float_difference(f64::MAX, f64::MAX, 1, 38).is_lt());
    assert!(compare_float_difference(f64::INFINITY, 0.0, u128::MAX, 0).is_gt());
}

#[test]
fn execution_validates_raw_float_range_offsets() {
    use goose_exec::test_utils::operators::window::execute_batches;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::col;
    let input = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
    let output = input.merge(&Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let keys = Vector::Flat(FlatVector::Float64 {
        values: vec![-1.5e308, 1.5e308].into(),
        nulls: None,
    });
    let batches = [RowVector::new(Arc::new(input.clone()), vec![keys]).unwrap()];
    let run = |offset| {
        let expr = WindowExpr {
            func: WindowFunc::Count,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("x"), true, false)],
            frame: Some(WindowFrame::Range {
                start: Bound::Preceding(RangeOffset::Float(OrderedF64(offset))),
                end: Bound::CurrentRow,
            }),
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        execute_batches(
            &batches,
            &input,
            &[expr],
            None,
            &output,
            &Default::default(),
        )
    };
    for invalid in [f64::NAN, -1.0, f64::NEG_INFINITY, f64::INFINITY] {
        assert_eq!(
            run(invalid).unwrap_err().code,
            goose_ir::ErrorCode::InvalidSql
        );
    }
}

#[test]
fn float_range_offsets_compare_exact_distances() {
    use goose_ir::ScalarValue::*;
    let off = |f| RangeOffset::Float(OrderedF64(f));
    let below_one = 1.0 - f64::EPSILON / 2.0;
    // (2^53 + 2) + 1 rounds to 2^53 + 4, and 1 + (1 - 2^-53) rounds to 2.
    for (lo, hi, f, expected) in [
        (
            Float64(9007199254740994.0),
            Float64(9007199254740996.0),
            1.0,
            Ordering::Greater,
        ),
        (
            Float64(9007199254740994.0),
            Float64(9007199254740996.0),
            2.0,
            Ordering::Equal,
        ),
        (Float64(1.0), Float64(2.0), below_one, Ordering::Greater),
        (Float32(1.0), Float32(2.0), below_one, Ordering::Greater),
        (Float32(1.0), Float32(2.0), 1.0, Ordering::Equal),
        (
            Float64(1e308),
            Float64(f64::INFINITY),
            1e308,
            Ordering::Greater,
        ),
        (Float64(-1e308), Float64(1e308), 1e308, Ordering::Greater),
        (
            Float64(-1.5e308),
            Float64(1.5e308),
            f64::INFINITY,
            Ordering::Less,
        ),
        (
            Float64(f64::NEG_INFINITY),
            Float64(-1e308),
            1e308,
            Ordering::Greater,
        ),
        (
            Float64(f64::MAX),
            Float64(f64::NAN),
            f64::MAX,
            Ordering::Greater,
        ),
    ] {
        assert_eq!(
            compare_offset(&hi, &lo, off(f), false),
            expected,
            "{lo:?} {hi:?}"
        );
        assert_eq!(compare_offset(&lo, &hi, off(f), true), expected.reverse());
    }
    for f in [f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
        for subtract in [false, true] {
            assert!(compare_offset(&Float64(f), &Float64(f), off(1e308), subtract).is_eq());
        }
    }
}

#[test]
fn sliding_numeric_acc_checks_output_decimal_precision_and_float_resets() {
    let mut acc = SlidingNumericAcc::default();
    acc.add_scalar(WindowFunc::Sum, ScalarValue::Decimal128(600, 5, 2), 1);
    acc.add_scalar(WindowFunc::Sum, ScalarValue::Decimal128(500, 5, 2), 1);
    assert_eq!(
        acc.finalize_scalar(
            WindowFunc::Sum,
            &DataType::Decimal(5, 2),
            &DataType::Decimal(5, 2),
        )
        .unwrap(),
        ScalarValue::Decimal128(1100, 5, 2)
    );
    // Narrower precision (3, 2) maxes at 999 -> must report overflow.
    assert!(
        acc.finalize_scalar(
            WindowFunc::Sum,
            &DataType::Decimal(5, 2),
            &DataType::Decimal(3, 2),
        )
        .is_err()
    );

    let mut f = SlidingNumericAcc::default();
    f.add_scalar(WindowFunc::Sum, ScalarValue::Float64(1e16), 1);
    f.reset_float();
    f.add_scalar(WindowFunc::Sum, ScalarValue::Float64(1.5), 1);
    assert_eq!(
        f.finalize_scalar(WindowFunc::Sum, &DataType::Float64, &DataType::Float64)
            .unwrap(),
        ScalarValue::Float64(1.5)
    );
}

#[test]
fn float_sum_to_unbounded_following_is_linear_and_exact() {
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::SortExpr;

    let rows = 200_000usize;
    let input = Schema::new(vec![
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Float64, false),
    ]);
    let mut fields = input.fields.clone();
    fields.push(Field::new("s", DataType::Float64, true));
    let output = Schema::new(fields.into_vec());
    // Half-integers keep every partial sum exact. The leading NaN must not
    // reach any frame that excludes it, as it would after a subtraction.
    let value = |i: usize| {
        if i == 0 {
            f64::NAN
        } else {
            (i % 7) as f64 * 0.5
        }
    };
    let schema = Arc::new(input.clone());
    let batches: Vec<_> = (0..rows)
        .step_by(4096)
        .map(|start| {
            let end = (start + 4096).min(rows);
            RowVector::new(
                schema.clone(),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: (start as i64..end as i64).collect::<Vec<_>>().into(),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Float64 {
                        values: (start..end).map(value).collect::<Vec<_>>().into(),
                        nulls: None,
                    }),
                ],
            )
            .unwrap()
        })
        .collect();
    let exprs = [WindowExpr {
        func: WindowFunc::Sum,
        args: vec![goose_ir::col("v")],
        partition_by: vec![],
        order_by: vec![SortExpr::new(goose_ir::col("o"), true, false)],
        frame: Some(WindowFrame::Rows {
            start: Bound::CurrentRow,
            end: Bound::UnboundedFollowing,
        }),
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
    }];
    let config = goose_exec::config::ExecutionConfig::default().with_num_drivers(2);
    let started = fastant::Instant::now();
    let out = goose_exec::test_utils::operators::window::execute_batches(
        &batches, &input, &exprs, None, &output, &config,
    )
    .unwrap();
    // Restarting the fold at every row would take 2 * 10^10 additions.
    let elapsed = started.elapsed();
    assert!(elapsed.as_secs() < 20, "took {elapsed:?}");
    let mut suffix = vec![0.0; rows + 1];
    for i in (1..rows).rev() {
        suffix[i] = suffix[i + 1] + value(i);
    }
    let mut checked = 0;
    for batch in &out {
        for row in batch.active_indices() {
            let (ScalarValue::Int64(o), ScalarValue::Float64(s)) = (
                batch.column(0).get_scalar(row),
                batch.column(2).get_scalar(row),
            ) else {
                panic!("unexpected window output")
            };
            if o == 0 {
                assert!(s.is_nan());
            } else {
                assert_eq!(s, suffix[o as usize], "row {o}");
            }
            checked += 1;
        }
    }
    assert_eq!(checked, rows);
}

#[test]
fn resolve_offset_target_validates_bounds_nulls_and_negative_offsets() {
    assert!(matches!(
        resolve_offset_target(WindowFunc::Lag, None, 2, 5).unwrap(),
        OffsetTarget::InBounds(1)
    ));
    assert!(matches!(
        resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Int64(3)), 2, 5).unwrap(),
        OffsetTarget::OutOfBounds
    ));
    assert!(matches!(
        resolve_offset_target(WindowFunc::Lead, Some(ScalarValue::Int64(2)), 2, 5).unwrap(),
        OffsetTarget::InBounds(4)
    ));
    assert!(matches!(
        resolve_offset_target(
            WindowFunc::Lead,
            Some(ScalarValue::Null(DataType::Int64)),
            2,
            5
        )
        .unwrap(),
        OffsetTarget::Null
    ));
    assert!(resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Int64(-1)), 2, 5).is_err());
}

#[test]
fn resolve_offset_target_accepts_every_integer_width() {
    let cases = [
        (ScalarValue::Int8(2), Some(0)),
        (ScalarValue::Int16(1), Some(1)),
        (ScalarValue::Int32(0), Some(2)),
        (ScalarValue::UInt8(2), Some(0)),
        (ScalarValue::UInt16(3), None),
        (ScalarValue::UInt32(1), Some(1)),
        (ScalarValue::UInt64(u64::MAX), None),
        (ScalarValue::Int64(i64::MAX), None),
    ];
    for (offset, lag) in cases {
        let got = resolve_offset_target(WindowFunc::Lag, Some(offset.clone()), 2, 5).unwrap();
        match (got, lag) {
            (OffsetTarget::InBounds(at), Some(want)) => assert_eq!(at, want, "{offset:?}"),
            (OffsetTarget::OutOfBounds, None) => {}
            _ => panic!("unexpected LAG target for {offset:?}"),
        }
        // LEAD saturates rather than overflowing the row index.
        let lead = resolve_offset_target(WindowFunc::Lead, Some(offset), usize::MAX - 1, 5);
        assert!(matches!(lead.unwrap(), OffsetTarget::OutOfBounds));
    }
    for negative in [
        ScalarValue::Int8(-1),
        ScalarValue::Int16(i16::MIN),
        ScalarValue::Int32(-3),
        ScalarValue::Int64(i64::MIN),
    ] {
        let error = resolve_offset_target(WindowFunc::Lead, Some(negative), 0, 5).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    }
    let error =
        resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Float64(1.0)), 0, 5).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::TypeMismatch);
}

#[test]
fn interval_range_offsets_handle_calendar_months_and_extremes() {
    use goose_ir::ScalarValue::*;
    let day = |y: i32, m: u32, d: u32| {
        Date32(i32::try_from(goose_ir::types::days_from_civil_wide(y, m, d)).unwrap())
    };
    let one_month = RangeOffset::interval(1, 0).unwrap();
    // Leap year 2024: Jan 31 + 1 month clamps to Feb 29.
    assert_eq!(
        compare_offset(&day(2024, 2, 29), &day(2024, 1, 31), one_month, false),
        Ordering::Equal
    );
    assert_eq!(
        compare_offset(&day(2024, 2, 28), &day(2024, 1, 31), one_month, false),
        Ordering::Less
    );
    assert_eq!(
        compare_offset(&day(2024, 3, 1), &day(2024, 1, 31), one_month, false),
        Ordering::Greater
    );
    // Non-leap year 2023: Jan 31 + 1 month clamps to Feb 28.
    assert_eq!(
        compare_offset(&day(2023, 2, 28), &day(2023, 1, 31), one_month, false),
        Ordering::Equal
    );
    // Timestamp fixed offset + extreme saturation without overflow.
    let one_hour = RangeOffset::interval(0, 3_600_000_000).unwrap();
    assert_eq!(
        compare_offset(
            &TimestampMicros(3_600_000_000),
            &TimestampMicros(0),
            one_hour,
            false
        ),
        Ordering::Equal
    );
    assert_eq!(
        compare_offset(
            &TimestampMicros(i64::MIN),
            &TimestampMicros(i64::MIN),
            RangeOffset::interval(i64::MAX, 0).unwrap(),
            true
        ),
        Ordering::Greater
    );
    assert!(RangeOffset::interval(-1, 0).is_err());
    assert!(RangeOffset::interval(0, -1).is_err());
}

#[test]
fn sliding_ignore_nulls_and_new_window_funcs_linear_on_large_partition() {
    use goose_exec::ExecutionConfig;
    use goose_exec::test_utils::operators::window::execute_batches;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::col_typed;
    use goose_ir::lit;

    let n = 20_000usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]));
    let seq_vals: Vec<ScalarValue> = (0..n as i64).map(ScalarValue::Int64).collect();
    // Sparse non-nulls every 25 rows.
    let val_vals: Vec<ScalarValue> = (0..n as i64)
        .map(|i| {
            if i % 25 == 0 {
                ScalarValue::Int64(i * 10)
            } else {
                ScalarValue::Null(DataType::Int64)
            }
        })
        .collect();
    let batch = RowVector::new_with_rows(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &seq_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &val_vals).unwrap(),
        ],
        n,
    )
    .unwrap();

    let order = vec![SortExpr::new(
        col_typed(None, "seq", DataType::Int64),
        true,
        false,
    )];
    let wide_frame = Some(WindowFrame::Rows {
        start: Bound::Preceding(2_500),
        end: Bound::Following(2_500),
    });
    let mk = |func: WindowFunc, args, frame, ignore_nulls, dt| WindowExpr {
        func,
        args,
        partition_by: Vec::new(),
        order_by: order.clone(),
        frame,
        filter: None,
        ignore_nulls,
        data_type: dt,
    };
    let exprs = vec![
        mk(
            WindowFunc::FirstValue,
            vec![col_typed(None, "val", DataType::Int64)],
            wide_frame,
            true,
            DataType::Int64,
        ),
        mk(
            WindowFunc::LastValue,
            vec![col_typed(None, "val", DataType::Int64)],
            wide_frame,
            true,
            DataType::Int64,
        ),
        mk(
            WindowFunc::NthValue,
            vec![col_typed(None, "val", DataType::Int64), lit(3i64)],
            wide_frame,
            true,
            DataType::Int64,
        ),
        mk(
            WindowFunc::Lag,
            vec![col_typed(None, "val", DataType::Int64), lit(1i64)],
            None,
            true,
            DataType::Int64,
        ),
        mk(
            WindowFunc::Lead,
            vec![col_typed(None, "val", DataType::Int64), lit(1i64)],
            None,
            true,
            DataType::Int64,
        ),
    ];
    let names = ["fv", "lv", "nv3", "lag1", "lead1"];
    let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, &names, None, &schema).unwrap());
    let out = execute_batches(
        &[batch],
        &schema,
        &exprs,
        None,
        &out_schema,
        &ExecutionConfig::default().with_num_drivers(1),
    )
    .unwrap();
    let merged = RowVector::concat(out_schema, &out).unwrap();
    assert_eq!(merged.num_rows, n);
    // Spot-check row 5000: frame is [2500, 7500], first non-null = 2500 -> 25000,
    // last = 7500 -> 75000, 3rd non-null = 2550 -> 25500, lag1 = 4975 -> 49750, lead1 = 5025 ->
    // 50250.
    assert_eq!(
        merged.column(2).get_scalar(5000),
        ScalarValue::Int64(25_000)
    );
    assert_eq!(
        merged.column(3).get_scalar(5000),
        ScalarValue::Int64(75_000)
    );
    assert_eq!(
        merged.column(4).get_scalar(5000),
        ScalarValue::Int64(25_500)
    );
    assert_eq!(
        merged.column(5).get_scalar(5000),
        ScalarValue::Int64(49_750)
    );
    assert_eq!(
        merged.column(6).get_scalar(5000),
        ScalarValue::Int64(50_250)
    );
}
