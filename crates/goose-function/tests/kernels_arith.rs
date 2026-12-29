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

use goose_function::kernels::cast_vector;
use goose_function::kernels::eval_abs;
use goose_function::kernels::eval_binary;
use goose_function::kernels::eval_unary_neg;
use goose_function::kernels::try_adjusted_decimal_product_selected;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn decimal_column_pairs_and_constants_check_only_valid_lanes() {
    let dt = DataType::Decimal(38, 0);
    let max = 10_i128.pow(38) - 1;
    let values = |v| ScalarValue::Decimal128(v, 38, 0);
    for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
        let operand = if op == BinaryOp::Sub { -2 } else { 2 };
        let constant = Vector::new_constant(values(operand), 2);
        let column = Vector::from_scalars(&dt, &[values(3), values(max)]).unwrap();
        for right in [&constant, &Vector::Flat(constant.to_flat())] {
            assert!(eval_binary(&column, op, right).is_err());
            let masked = Vector::Flat(
                column
                    .to_flat()
                    .with_validity(Some(Bitmap::from_bools(&[true, false]))),
            );
            let result = eval_binary(&masked, op, right).unwrap();
            assert!(result.is_null(1));
            assert_eq!(
                result.get_scalar(0),
                goose_ir::decimal::arithmetic(&values(3), op, &values(operand)).unwrap()
            );
        }
    }
}

#[test]
fn mixed_width_decimal_products_match_the_scalar_result_in_both_orders() {
    let ty = DataType::Decimal(38, 0);
    let value = |v| ScalarValue::Decimal128(v, 38, 0);
    for wide_first in [false, true] {
        let mut coefficients = [i128::from(i64::MIN), (1_i128 << 88) + 7, -(1_i128 << 90)];
        if wide_first {
            coefficients.reverse();
        }
        let left = Vector::from_scalars(&ty, &coefficients.map(value)).unwrap();
        let right = Vector::new_constant(value(-3), 3);
        for right in [&right, &Vector::Flat(right.to_flat())] {
            let products = eval_binary(&left, BinaryOp::Mul, right).unwrap();
            for (row, c) in coefficients.iter().enumerate() {
                assert_eq!(products.get_scalar(row), value(c * -3));
            }
        }
    }
}

#[test]
fn decimal_broadcast_alignment_preserves_wide_cancellation() {
    let scale = 10_i128.pow(35);
    let rhs = Vector::from_scalars(
        &DataType::Decimal(38, 1),
        &[ScalarValue::Decimal128(-900 * scale, 38, 1)],
    )
    .unwrap();
    // This constant cannot be rescaled in i128, but cancellation gives a valid result.
    let large = Vector::new_constant(ScalarValue::Decimal128(172 * scale, 38, 0), 1);
    let small = Vector::new_constant(ScalarValue::Int32(3), 1);
    for (left, right) in [
        (&large, &rhs),
        (&rhs, &large),
        (&small, &rhs),
        (&rhs, &small),
    ] {
        let expected =
            goose_ir::decimal::arithmetic(&left.get_scalar(0), BinaryOp::Add, &right.get_scalar(0))
                .unwrap();
        assert_eq!(
            eval_binary(left, BinaryOp::Add, right)
                .unwrap()
                .get_scalar(0),
            expected
        );
    }
}

#[test]
fn checked_batches_report_only_visible_overflow_for_constants_and_columns() {
    for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
        let (bad, operand, good) = match op {
            BinaryOp::Add => (i32::MAX, 1, 4),
            BinaryOp::Sub => (i32::MIN, 1, 2),
            BinaryOp::Mul => (i32::MIN, -1, -3),
            _ => unreachable!(),
        };
        for row in [0, 63, 64, 128] {
            let mut raw = [3_i32; 129];
            raw[row] = bad;
            let left = Vector::Flat(FlatVector::Int32 {
                values: goose_vector::AlignedBuffer::from_slice(&raw),
                nulls: None,
            });
            let literal = Vector::new_constant(ScalarValue::Int32(operand), raw.len());
            for right in [&literal, &Vector::Flat(literal.to_flat())] {
                let err = eval_binary(&left, op, right).unwrap_err();
                assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
            }
            let mut valid = [true; 129];
            valid[row] = false;
            let right = Vector::Flat(FlatVector::Int32 {
                values: goose_vector::AlignedBuffer::new_filled(operand, raw.len()),
                nulls: Some(Bitmap::from_bools(&valid)),
            });
            let out = eval_binary(&left, op, &right).unwrap();
            assert!(out.is_null(row));
            assert_eq!(
                out.get_scalar((row + 1) % raw.len()),
                ScalarValue::Int32(good)
            );
        }
    }
}

#[test]
fn signed_arithmetic_skips_null_payloads_in_both_flat_paths() {
    let rhs = Vector::new_constant(ScalarValue::Int64(1), 2);
    let values = goose_vector::AlignedBuffer::from_slice(&[i64::MAX, 2]);
    let left = |nulls| {
        Vector::Flat(FlatVector::Int64 {
            values: values.clone(),
            nulls,
        })
    };
    let right_flat = Vector::Flat(rhs.to_flat());
    for right in [&rhs, &right_flat] {
        let masked = left(Some(Bitmap::from_bools(&[false, true])));
        let computed = eval_binary(&masked, BinaryOp::Add, right).unwrap();
        assert!(computed.is_null(0));
        assert_eq!(computed.get_scalar(1), ScalarValue::Int64(3));
        let err = eval_binary(&left(None), BinaryOp::Add, right).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
    }
}

#[test]
fn decimal_add_sub_and_fused_constant_div_match_scalar_bit_for_bit() {
    let raw_a = vec![0i128, 12345, -987654, 9_999_999, -9_999_999, 777];
    let raw_b = vec![500i128, -45, 987654, 1_234_567, -1_234_567, 1];
    let nulls = Some(Bitmap::from_bools(&[true, true, true, true, true, false]));
    let lhs = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&raw_a),
        precision: 7,
        scale: 2,
        nulls: nulls.clone(),
    });
    let rhs = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&raw_b),
        precision: 7,
        scale: 2,
        nulls: None,
    });

    // 1. Fast branchless Decimal128 Add / Sub (precision 7 + 7 -> 8, cannot overflow).
    for op in [BinaryOp::Add, BinaryOp::Sub] {
        let out = eval_binary(&lhs, op, &rhs).unwrap();
        assert!(out.is_null(5));
        for i in 0..5 {
            let expected = if op == BinaryOp::Add {
                raw_a[i] + raw_b[i]
            } else {
                raw_a[i] - raw_b[i]
            };
            assert_eq!(out.get_scalar(i), ScalarValue::Decimal128(expected, 8, 2));
        }
    }

    // 2. NULL lane holding huge i128::MAX falls back to checked path without false overflow.
    let huge_masked = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[i128::MAX, 100]),
        precision: 38,
        scale: 2,
        nulls: Some(Bitmap::from_bools(&[false, true])),
    });
    let one = Vector::new_constant(ScalarValue::Decimal128(1, 38, 2), 2);
    let added = eval_binary(&huge_masked, BinaryOp::Add, &one).unwrap();
    assert!(added.is_null(0));
    assert_eq!(added.get_scalar(1), ScalarValue::Decimal128(101, 38, 2));

    // 3. Fused Decimal128 / constant -> Float64 (power-of-2 and non-power-of-2) bit-identical to
    //    scalar ((v as f64) / 10^scale) / y, plus wide (> i64::MAX) fallback and div-by-zero.
    for divisor in [2i32, -4, 3, 100] {
        let c = Vector::new_constant(ScalarValue::Int32(divisor), raw_a.len());
        let out = eval_binary(&lhs, BinaryOp::Div, &c).unwrap();
        assert!(out.is_null(5));
        for (i, &v) in raw_a.iter().enumerate().take(5) {
            let expected = ((v as f64) / 100.0) / f64::from(divisor);
            let ScalarValue::Float64(actual) = out.get_scalar(i) else {
                panic!("expected Float64");
            };
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "bit mismatch for v={v} / {divisor}"
            );
        }
    }

    // Wide Decimal128 (> i64::MAX) falls back cleanly.
    let wide_val: i128 = 10i128.pow(25) + 12345;
    let wide = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[wide_val, -wide_val]),
        precision: 30,
        scale: 2,
        nulls: None,
    });
    let two = Vector::new_constant(ScalarValue::Int32(2), 2);
    let out = eval_binary(&wide, BinaryOp::Div, &two).unwrap();
    assert_eq!(
        out.get_scalar(0),
        ScalarValue::Float64((wide_val as f64 / 100.0) / 2.0)
    );
    assert_eq!(
        out.get_scalar(1),
        ScalarValue::Float64((-wide_val as f64 / 100.0) / 2.0)
    );

    // Division by zero on active rows errors; all-NULL input stays NULL.
    let zero = Vector::new_constant(ScalarValue::Int32(0), raw_a.len());
    let err = eval_binary(&lhs, BinaryOp::Div, &zero).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    let all_null = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[100, 200]),
        precision: 7,
        scale: 2,
        nulls: Some(Bitmap::from_bools(&[false, false])),
    });
    let zero2 = Vector::new_constant(ScalarValue::Int32(0), 2);
    let null_out = eval_binary(&all_null, BinaryOp::Div, &zero2).unwrap();
    assert!(null_out.is_null(0) && null_out.is_null(1));

    // Near-subnormal and out-of-range power-of-2 boundary cases must fall back from `d * y`
    // fusion and stay bit-identical to `((v as f64) / 10^scale) / y`.
    let tiny_dec = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[1, -7, 123_456_789]),
        precision: 20,
        scale: 18,
        nulls: None,
    });
    for y in [
        f64::from_bits(0x4640_0000_0000_0000), // 2^101 (just outside 2^100 guard)
        f64::from_bits(0x39A0_0000_0000_0000), // 2^-101 (just outside 2^-100 guard)
        2f64.powi(970),                        // produces subnormal result for 1e-18 / 2^970
    ] {
        let rhs_c = Vector::new_constant(ScalarValue::Float64(y), 3);
        let out = eval_binary(&tiny_dec, BinaryOp::Div, &rhs_c).unwrap();
        let d = 10f64.powi(18);
        for (i, &v) in [1i128, -7, 123_456_789].iter().enumerate() {
            let expected = ((v as f64) / d) / y;
            let ScalarValue::Float64(actual) = out.get_scalar(i) else {
                panic!("expected Float64");
            };
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "near-subnormal bit mismatch for v={v} / {y:e}"
            );
        }
    }
    // Scale > 18 also falls back from `d * y` fusion and stays bit-identical.
    let high_scale = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[1, -5]),
        precision: 22,
        scale: 20,
        nulls: None,
    });
    let two_hs = Vector::new_constant(ScalarValue::Int32(2), 2);
    let out_hs = eval_binary(&high_scale, BinaryOp::Div, &two_hs).unwrap();
    for (i, &v) in [1i128, -5].iter().enumerate() {
        let expected = ((v as f64) / 10f64.powi(20)) / 2.0;
        let ScalarValue::Float64(actual) = out_hs.get_scalar(i) else {
            panic!("expected Float64");
        };
        assert_eq!(actual.to_bits(), expected.to_bits());
    }

    // 4. Cast Decimal128 -> Float64 fast path matches scalar across narrow, wide, and scale=0.
    let cast_narrow = cast_vector(&lhs, &DataType::Float64).unwrap();
    assert!(cast_narrow.is_null(5));
    for (i, &v) in raw_a.iter().enumerate().take(5) {
        let ScalarValue::Float64(actual) = cast_narrow.get_scalar(i) else {
            panic!("expected Float64");
        };
        assert_eq!(actual.to_bits(), ((v as f64) / 100.0).to_bits());
    }
    let cast_wide = cast_vector(&wide, &DataType::Float64).unwrap();
    assert_eq!(
        cast_wide.get_scalar(0),
        ScalarValue::Float64(wide_val as f64 / 100.0)
    );
}

#[test]
fn decimal_fast_paths_match_slow_paths_on_overflow_halfway_above_2p53_and_null_zero() {
    // 1. Add/Sub overflow & boundary agreement with `fixed_arithmetic` slow path. Precision 38
    //    (limit 10^38) keeps output precision=38 so addition/subtraction can genuinely overflow or
    //    land at exact 10^38 - 1.
    let max_p38 = 10i128.pow(38) - 1;
    let boundary_cases = [
        (max_p38, 0i128, BinaryOp::Add, Ok(max_p38)),
        (
            max_p38,
            1i128,
            BinaryOp::Add,
            Err(goose_ir::ErrorCode::Overflow),
        ),
        (
            -max_p38,
            -1i128,
            BinaryOp::Add,
            Err(goose_ir::ErrorCode::Overflow),
        ),
        (
            -max_p38,
            1i128,
            BinaryOp::Sub,
            Err(goose_ir::ErrorCode::Overflow),
        ),
        (
            max_p38,
            -1i128,
            BinaryOp::Sub,
            Err(goose_ir::ErrorCode::Overflow),
        ),
        (max_p38 - 5, 5i128, BinaryOp::Add, Ok(max_p38)),
    ];
    for (a, b, op, expected) in boundary_cases {
        let lhs = Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&[a]),
            precision: 38,
            scale: 2,
            nulls: None,
        });
        let rhs_col = Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&[b]),
            precision: 38,
            scale: 2,
            nulls: None,
        });
        let rhs_const = Vector::new_constant(ScalarValue::Decimal128(b, 38, 2), 1);
        let slow = goose_ir::decimal::fixed_arithmetic((a, 2), op, (b, 2), 38, 2);
        for rhs in [&rhs_col, &rhs_const] {
            let fast = eval_binary(&lhs, op, rhs);
            match (expected, &slow, &fast) {
                (Ok(exp), Ok(sv), Ok(fv)) => {
                    assert_eq!(*sv, exp);
                    assert_eq!(fv.get_scalar(0), ScalarValue::Decimal128(exp, 38, 2));
                }
                (Err(code), Err(se), Err(fe)) => {
                    assert_eq!(se.code(), code);
                    assert_eq!(fe.code, code);
                }
                other => panic!("mismatch for ({a}, {b}, {op:?}): {other:?}"),
            }
        }
    }

    // 2. Divide by constant vs flat-RHS slow path on negative values, exact .5 midpoints, and
    //    values with |v| > 2^53 (ties-to-even IEEE-754 rounding boundary).
    let p53 = 1i128 << 53;
    let test_vals: Vec<i128> = vec![
        0,
        1,
        -1,
        2,
        -2,
        3,
        -3,
        5,
        -5,
        7,
        -7,
        15,
        -15,
        25,
        -25,
        50,
        -50,
        100,
        -100,
        105,
        -105,
        p53 - 1,
        p53,
        p53 + 1,
        p53 + 2,
        p53 + 3,
        -(p53 - 1),
        -p53,
        -(p53 + 1),
        -(p53 + 2),
        -(p53 + 3),
        i128::from(i64::MAX - 1),
        -i128::from(i64::MAX - 1),
        12345, // masked NULL slot
    ];
    let mut valid = vec![true; test_vals.len()];
    *valid.last_mut().unwrap() = false;
    let nulls = Some(Bitmap::from_bools(&valid));
    for scale in [0i8, 2, 6] {
        let lhs = Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&test_vals),
            precision: 19,
            scale,
            nulls: nulls.clone(),
        });
        // 3. Cast Decimal128 -> Float64 (including |v| > 2^53) vs exact single-rounded reference.
        let cast_out = cast_vector(&lhs, &DataType::Float64).unwrap();
        assert!(cast_out.is_null(test_vals.len() - 1));
        for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
            let slow_f = goose_ir::decimal::to_f64(v, scale);
            let ScalarValue::Float64(fast_f) = cast_out.get_scalar(i) else {
                panic!("expected Float64");
            };
            assert_eq!(
                fast_f.to_bits(),
                slow_f.to_bits(),
                "cast mismatch for v={v} scale={scale}"
            );
        }
        // Fused Decimal128 / Constant vs flat-RHS slow path (all divisors: pow2, neg, odd).
        for divisor in [2i32, -2, 4, -4, 3, -3, 5, -5] {
            let rhs_const = Vector::new_constant(ScalarValue::Int32(divisor), test_vals.len());
            let rhs_flat = Vector::Flat(rhs_const.to_flat());
            let fast = eval_binary(&lhs, BinaryOp::Div, &rhs_const).unwrap();
            let slow = eval_binary(&lhs, BinaryOp::Div, &rhs_flat).unwrap();
            assert!(fast.is_null(test_vals.len() - 1) && slow.is_null(test_vals.len() - 1));
            for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
                let (ScalarValue::Float64(f), ScalarValue::Float64(s)) =
                    (fast.get_scalar(i), slow.get_scalar(i))
                else {
                    panic!("expected Float64");
                };
                assert_eq!(
                    f.to_bits(),
                    s.to_bits(),
                    "div mismatch for v={v} scale={scale} / {divisor}",
                );
            }
        }
        // 4. NULL divisor and Float64 0.0 divisor match slow path bit-for-bit.
        let rhs_null = Vector::new_constant(ScalarValue::Null(DataType::Int32), test_vals.len());
        let fast_null = eval_binary(&lhs, BinaryOp::Div, &rhs_null).unwrap();
        let slow_null =
            eval_binary(&lhs, BinaryOp::Div, &Vector::Flat(rhs_null.to_flat())).unwrap();
        for i in 0..test_vals.len() {
            assert!(fast_null.is_null(i) && slow_null.is_null(i));
        }
        let rhs_fzero = Vector::new_constant(ScalarValue::Float64(0.0), test_vals.len());
        let fast_fz = eval_binary(&lhs, BinaryOp::Div, &rhs_fzero).unwrap();
        let slow_fz = eval_binary(&lhs, BinaryOp::Div, &Vector::Flat(rhs_fzero.to_flat())).unwrap();
        assert!(fast_fz.is_null(test_vals.len() - 1) && slow_fz.is_null(test_vals.len() - 1));
        for (i, &v) in test_vals.iter().enumerate().take(test_vals.len() - 1) {
            let (ScalarValue::Float64(f), ScalarValue::Float64(s)) =
                (fast_fz.get_scalar(i), slow_fz.get_scalar(i))
            else {
                panic!("expected Float64");
            };
            if s.is_nan() {
                assert!(f.is_nan(), "expected NaN for v={v}");
            } else {
                assert_eq!(f.to_bits(), s.to_bits());
            }
        }
    }
}

#[test]
fn adjusted_decimal_product_single_pass_matches_checked_and_falls_back() {
    let mk_dec = |vals: Vec<i128>, precision: u8, scale: i8, nulls: Option<Bitmap>| {
        Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from(vals),
            precision,
            scale,
            nulls,
        })
    };
    let n = 64usize;
    let factors: Vec<i128> = (0..n).map(|i| (i as i128 - 20) * 123_456).collect();
    let inputs: Vec<i128> = (0..n).map(|i| (i as i128 % 11) - 5).collect();
    let factor_vec = mk_dec(factors.clone(), 15, 2, None);
    let input_vec = mk_dec(inputs.clone(), 15, 2, None);
    let lit = ScalarValue::Decimal128(100, 15, 2);
    let inter = DataType::Decimal(16, 2);
    let out_dt = DataType::Decimal(31, 4);

    for (op, left_lit) in [
        (BinaryOp::Add, false),
        (BinaryOp::Sub, false),
        (BinaryOp::Sub, true),
    ] {
        let got = try_adjusted_decimal_product_selected(
            &factor_vec,
            &input_vec,
            &lit,
            (op, left_lit),
            &inter,
            &out_dt,
            None,
        )
        .expect("narrow values must take single-pass fast path");
        for i in 0..n {
            let adj = match (op, left_lit) {
                (BinaryOp::Add, _) => inputs[i] + 100,
                (BinaryOp::Sub, false) => inputs[i] - 100,
                (BinaryOp::Sub, true) => 100 - inputs[i],
                _ => unreachable!(),
            };
            assert_eq!(
                got.get_scalar(i),
                ScalarValue::Decimal128(factors[i] * adj, 31, 4)
            );
        }
    }

    // Wide i128 factor (> i64::MAX) must fall back to checked i128 path and match exactly.
    let mut wide_factors = factors.clone();
    wide_factors[17] = 10_i128.pow(20);
    let wide_vec = mk_dec(wide_factors.clone(), 22, 2, None);
    let wide_out = try_adjusted_decimal_product_selected(
        &wide_vec,
        &input_vec,
        &lit,
        (BinaryOp::Sub, true),
        &inter,
        &DataType::Decimal(38, 4),
        None,
    )
    .expect("wide i128 product still fits Decimal(38, 4)");
    assert_eq!(
        wide_out.get_scalar(17),
        ScalarValue::Decimal128(10_i128.pow(20) * (100 - inputs[17]), 38, 4)
    );

    // Inactive lane overflowing precision must still succeed when masked out by `active`.
    let mut bad_factors = factors;
    bad_factors[5] = 10_i128.pow(35);
    let active = Bitmap::from_bools(&(0..n).map(|i| i != 5).collect::<Vec<_>>());
    let masked_factor = mk_dec(bad_factors, 36, 2, Some(active.clone()));
    let masked_input = mk_dec(inputs, 15, 2, Some(active.clone()));
    let masked_out = try_adjusted_decimal_product_selected(
        &masked_factor,
        &masked_input,
        &lit,
        (BinaryOp::Add, false),
        &inter,
        &DataType::Decimal(38, 4),
        Some(&active),
    )
    .expect("inactive overflowing lane must be ignored");
    assert!(masked_out.is_null(5));
    assert!(!masked_out.is_null(6));
}

fn decimal_dict(values: &[i128], codes: &[u32], nulls: Option<Bitmap>) -> Vector {
    Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(codes),
        values: Arc::new(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(values),
            precision: 15,
            scale: 2,
            nulls: None,
        }),
        nulls,
    })
}

fn assert_same_rows(actual: &Vector, expected: &Vector) {
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual.data_type(), expected.data_type());
    for row in 0..expected.len() {
        assert_eq!(
            actual.get_scalar(row),
            expected.get_scalar(row),
            "row {row}"
        );
    }
}

#[test]
fn broadcast_against_dictionary_shares_codes_and_matches_flat() {
    let n = 64;
    let entries = [0i128, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let codes: Vec<u32> = (0..n).map(|i| (i % entries.len()) as u32).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 7 != 3).collect();
    for nulls in [None, Some(Bitmap::from_bools(&valid))] {
        let discount = decimal_dict(&entries, &codes, nulls);
        let flat = Vector::Flat(discount.to_flat());
        let one = Vector::new_constant(ScalarValue::Decimal128(100, 15, 2), n);
        for (op, constant_left) in [
            (BinaryOp::Sub, true),
            (BinaryOp::Add, true),
            (BinaryOp::Mul, false),
            (BinaryOp::Sub, false),
        ] {
            let (actual, expected) = if constant_left {
                (
                    eval_binary(&one, op, &discount).unwrap(),
                    eval_binary(&one, op, &flat).unwrap(),
                )
            } else {
                (
                    eval_binary(&discount, op, &one).unwrap(),
                    eval_binary(&flat, op, &one).unwrap(),
                )
            };
            let (Vector::Dictionary(out), Vector::Dictionary(input)) = (&actual, &discount) else {
                panic!("broadcast over a dictionary must stay a dictionary");
            };
            assert_eq!(out.values.len(), entries.len());
            assert_eq!(
                out.indices.as_slice().as_ptr(),
                input.indices.as_slice().as_ptr()
            );
            assert_same_rows(&actual, &expected);
        }
    }
}

#[test]
fn unreferenced_dictionary_entries_cannot_raise_errors() {
    let n = 40;
    // Entry 0 is a zero divisor that no row references.
    let codes: Vec<u32> = (0..n).map(|i| 1 + (i % 2) as u32).collect();
    let divisors = decimal_dict(&[0, 500, 250], &codes, None);
    let ten = Vector::new_constant(ScalarValue::Decimal128(1000, 15, 2), n);
    let flat = Vector::Flat(divisors.to_flat());
    for op in [BinaryOp::Div, BinaryOp::Mod] {
        assert_same_rows(
            &eval_binary(&ten, op, &divisors).unwrap(),
            &eval_binary(&ten, op, &flat).unwrap(),
        );
    }
    // Entry 0 overflows on addition and no row references it.
    let wide = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&codes),
        values: Arc::new(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&[i64::MAX, 1, 2]),
            nulls: None,
        }),
        nulls: None,
    });
    let one = Vector::new_constant(ScalarValue::Int64(1), n);
    assert_same_rows(
        &eval_binary(&wide, BinaryOp::Add, &one).unwrap(),
        &eval_binary(&Vector::Flat(wide.to_flat()), BinaryOp::Add, &one).unwrap(),
    );
    // An entry referenced only by a NULL row is also ignored.
    let valid: Vec<bool> = (0..n).map(|i| i != 5).collect();
    let mut masked_codes = codes.clone();
    masked_codes[5] = 0;
    let masked = decimal_dict(
        &[0, 500, 250],
        &masked_codes,
        Some(Bitmap::from_bools(&valid)),
    );
    let out = eval_binary(&ten, BinaryOp::Div, &masked).unwrap();
    assert!(out.is_null(5));
    assert_same_rows(
        &out,
        &eval_binary(&ten, BinaryOp::Div, &Vector::Flat(masked.to_flat())).unwrap(),
    );
    // A referenced zero divisor still reports the error.
    let mut zero_codes = codes;
    zero_codes[9] = 0;
    let zero = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&zero_codes),
        values: Arc::new(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&[0, 3, 4]),
            nulls: None,
        }),
        nulls: None,
    });
    let int_ten = Vector::new_constant(ScalarValue::Int64(10), n);
    let err = eval_binary(&int_ten, BinaryOp::IntDiv, &zero).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    // A referenced overflowing entry still reports the error.
    let mut max_codes = zero_codes.clone();
    max_codes[9] = 1;
    max_codes[11] = 0;
    let overflow = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&max_codes),
        values: Arc::new(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&[i64::MAX, 1, 2]),
            nulls: None,
        }),
        nulls: None,
    });
    let err = eval_binary(&overflow, BinaryOp::Add, &one).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn decimal_dictionary_operands_match_flattened_operands() {
    let n = 50;
    let prices: Vec<i128> = (0..n).map(|i| (i as i128 - 25) * 12_345).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 9 != 4).collect();
    let price = |nulls: Option<Bitmap>| {
        Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&prices),
            precision: 15,
            scale: 2,
            nulls,
        })
    };
    let codes: Vec<u32> = (0..n).map(|i| (i * 7 % 11) as u32).collect();
    let entries: Vec<i128> = (0..11).map(|i| i * 3 - 10).collect();
    let dict_valid: Vec<bool> = (0..n).map(|i| i % 5 != 2).collect();
    // A NULL row may carry an out-of-range code; it must not be read.
    let mut stray = codes.clone();
    stray[2] = 999;
    let dicts = [
        decimal_dict(&entries, &codes, None),
        decimal_dict(&entries, &codes, Some(Bitmap::from_bools(&dict_valid))),
        decimal_dict(&entries, &stray, Some(Bitmap::from_bools(&dict_valid))),
    ];
    for flat in [price(None), price(Some(Bitmap::from_bools(&valid)))] {
        for dict in &dicts {
            let dict_flat = Vector::Flat(dict.to_flat());
            for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
                assert_same_rows(
                    &eval_binary(&flat, op, dict).unwrap(),
                    &eval_binary(&flat, op, &dict_flat).unwrap(),
                );
                assert_same_rows(
                    &eval_binary(dict, op, &flat).unwrap(),
                    &eval_binary(&dict_flat, op, &flat).unwrap(),
                );
                assert_same_rows(
                    &eval_binary(dict, op, &dicts[0]).unwrap(),
                    &eval_binary(&dict_flat, op, &Vector::Flat(dicts[0].to_flat())).unwrap(),
                );
            }
        }
    }
    // Overflow on a referenced dictionary entry is reported as for a flat operand.
    let huge = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1, 0]),
        values: Arc::new(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&[10_i128.pow(38) - 1, 1]),
            precision: 38,
            scale: 0,
            nulls: None,
        }),
        nulls: None,
    });
    let column = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[1i128, 2, 3]),
        precision: 38,
        scale: 0,
        nulls: None,
    });
    let err = eval_binary(&huge, BinaryOp::Add, &column).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn adjusted_product_reads_dictionaries_and_broadcasts_like_flat_vectors() {
    let n = 64usize;
    let prices: Vec<i128> = (0..n).map(|i| (i as i128 - 20) * 123_456).collect();
    let entries: Vec<i128> = (0..11).collect();
    let codes: Vec<u32> = (0..n).map(|i| (i * 5 % 11) as u32).collect();
    let lit = ScalarValue::Decimal128(100, 15, 2);
    let inter = DataType::Decimal(16, 2);
    let out_dt = DataType::Decimal(31, 4);
    let active = Bitmap::from_bools(&(0..n).map(|i| i % 6 != 1).collect::<Vec<_>>());
    let flat_price = |nulls: Option<Bitmap>| {
        Vector::Flat(FlatVector::Decimal128 {
            values: goose_vector::AlignedBuffer::from_slice(&prices),
            precision: 15,
            scale: 2,
            nulls,
        })
    };
    let price_codes: Vec<u32> = (0..n as u32).collect();
    for mask in [None, Some(&active)] {
        let nulls = mask.cloned();
        let discount = decimal_dict(&entries, &codes, nulls.clone());
        let price_dict = decimal_dict(&prices, &price_codes, nulls.clone());
        let broadcast = Vector::new_constant(ScalarValue::Decimal128(4_321, 15, 2), n);
        let factors = [flat_price(nulls.clone()), price_dict, broadcast];
        let inputs = [
            discount.clone(),
            Vector::Flat(discount.to_flat()),
            Vector::new_constant(ScalarValue::Decimal128(7, 15, 2), n),
        ];
        for factor in &factors {
            for input in &inputs {
                for adjustment in [
                    (BinaryOp::Add, false),
                    (BinaryOp::Sub, false),
                    (BinaryOp::Sub, true),
                ] {
                    let flat_factor = Vector::Flat(factor.to_flat()).with_active_rows(mask);
                    let flat_input = Vector::Flat(input.to_flat()).with_active_rows(mask);
                    let expected = try_adjusted_decimal_product_selected(
                        &Vector::Flat(flat_factor.unwrap().to_flat()),
                        &Vector::Flat(flat_input.unwrap().to_flat()),
                        &lit,
                        adjustment,
                        &inter,
                        &out_dt,
                        mask,
                    )
                    .expect("flat operands take the fused product");
                    let actual = try_adjusted_decimal_product_selected(
                        factor, input, &lit, adjustment, &inter, &out_dt, mask,
                    )
                    .expect("encoded operands take the fused product");
                    assert_same_rows(&actual, &expected);
                }
            }
        }
    }

    // An unreferenced wide entry rejects the narrow pass but not the product.
    let mut wide_entries = entries.clone();
    wide_entries.push(10_i128.pow(20));
    let wide = decimal_dict(&wide_entries, &codes, None);
    let wide_out = try_adjusted_decimal_product_selected(
        &flat_price(None),
        &wide,
        &lit,
        (BinaryOp::Sub, true),
        &inter,
        &out_dt,
        None,
    )
    .expect("referenced entries fit the declared types");
    for (i, &code) in codes.iter().enumerate() {
        assert_eq!(
            wide_out.get_scalar(i),
            ScalarValue::Decimal128(prices[i] * (100 - entries[code as usize]), 31, 4)
        );
    }
    // Dictionary NULLs that differ from the active rows are not fused.
    let other = Bitmap::from_bools(&(0..n).map(|i| i != 3).collect::<Vec<_>>());
    let mismatched = decimal_dict(&entries, &codes, Some(other));
    assert!(
        try_adjusted_decimal_product_selected(
            &flat_price(None),
            &mismatched,
            &lit,
            (BinaryOp::Sub, true),
            &inter,
            &out_dt,
            None,
        )
        .is_none()
    );
}

#[test]
fn checked_div_mod_neg_abs_handle_min_and_null_lanes_without_panicking() {
    let valid_min = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
        nulls: None,
    });
    let neg_one = Vector::new_constant(ScalarValue::Int64(-1), 2);
    let zero = Vector::new_constant(ScalarValue::Int64(0), 2);
    assert!(eval_binary(&valid_min, BinaryOp::IntDiv, &neg_one).is_err());
    assert_eq!(
        eval_binary(&valid_min, BinaryOp::Mod, &neg_one)
            .unwrap()
            .get_scalar(0),
        ScalarValue::Int64(0)
    );
    assert!(eval_unary_neg(&valid_min).is_err());
    assert!(eval_abs(&valid_min).is_err());

    // Inactive/NULL lane carrying i64::MIN or dividing by constant 0 must NOT error or panic.
    let masked_min = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
        nulls: Some(Bitmap::from_bools(&[false, true])),
    });
    let div_res = eval_binary(&masked_min, BinaryOp::IntDiv, &neg_one).unwrap();
    assert!(div_res.is_null(0));
    assert_eq!(div_res.get_scalar(1), ScalarValue::Int64(-10));
    let mod_res = eval_binary(&masked_min, BinaryOp::Mod, &neg_one).unwrap();
    assert!(mod_res.is_null(0));
    assert_eq!(mod_res.get_scalar(1), ScalarValue::Int64(0));
    let neg_res = eval_unary_neg(&masked_min).unwrap();
    assert!(neg_res.is_null(0));
    assert_eq!(neg_res.get_scalar(1), ScalarValue::Int64(-10));
    let abs_res = eval_abs(&masked_min).unwrap();
    assert!(abs_res.is_null(0));
    assert_eq!(abs_res.get_scalar(1), ScalarValue::Int64(10));

    let all_null = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1, 2]),
        nulls: Some(Bitmap::from_bools(&[false, false])),
    });
    let div_zero = eval_binary(&all_null, BinaryOp::IntDiv, &zero).unwrap();
    assert!(div_zero.is_null(0) && div_zero.is_null(1));
    let mod_zero = eval_binary(&all_null, BinaryOp::Mod, &zero).unwrap();
    assert!(mod_zero.is_null(0) && mod_zero.is_null(1));

    let empty = Vector::Flat(FlatVector::Int32 {
        values: AlignedBuffer::empty(),
        nulls: None,
    });
    let empty_zero = Vector::new_constant(ScalarValue::Int32(0), 0);
    assert_eq!(
        eval_binary(&empty, BinaryOp::IntDiv, &empty_zero)
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn kernels_unary_extract_case_and_length_matrix_snapshot() {
    use goose_function::test_utils::convert_string_case;
    use goose_function::test_utils::eval_extract_year;
    use goose_function::test_utils::eval_octet_length;
    use goose_function::test_utils::eval_string_length;
    use goose_function::test_utils::eval_string_length_with_active;
    use goose_function::test_utils::eval_string_upper_lower;
    use goose_function::test_utils::eval_string_upper_lower_with_active;
    use goose_function::test_utils::eval_unary_not;

    let mut report = String::new();

    // 1. eval_unary_not (Constant null/bool/err, Flat bool/err)
    assert!(
        eval_unary_not(&Vector::new_null(DataType::Null, 2))
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        eval_unary_not(&Vector::new_constant(ScalarValue::Boolean(true), 2))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Boolean(false)
    );
    assert_eq!(
        eval_unary_not(&Vector::new_constant(ScalarValue::Int32(1), 2))
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );
    let flat_b = Vector::from_scalars(
        &DataType::Boolean,
        &[
            ScalarValue::Boolean(true),
            ScalarValue::Boolean(false),
            ScalarValue::Null(DataType::Boolean),
        ],
    )
    .unwrap();
    let not_b = eval_unary_not(&flat_b).unwrap();
    report.push_str(&format!(
        "unary_not => [{:?}, {:?}, {:?}]\n",
        not_b.get_scalar(0),
        not_b.get_scalar(1),
        not_b.get_scalar(2)
    ));
    assert_eq!(
        eval_unary_not(&Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap())
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );

    // 2. eval_extract_year (Constant null/Date32/TimestampMicros/err, Flat
    //    Date32/TimestampMicros/err)
    let d_2024 = goose_ir::days_from_civil(2024, 2, 29);
    let ts_1969 = -1_i64;
    assert!(
        eval_extract_year(&Vector::new_null(DataType::Date32, 2))
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        eval_extract_year(&Vector::new_constant(ScalarValue::Date32(d_2024), 2))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Int32(2024)
    );
    assert_eq!(
        eval_extract_year(&Vector::new_constant(
            ScalarValue::TimestampMicros(ts_1969),
            2
        ))
        .unwrap()
        .get_scalar(0),
        ScalarValue::Int32(1969)
    );
    assert_eq!(
        eval_extract_year(&Vector::new_constant(ScalarValue::Int32(1), 2))
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );
    let flat_dates = Vector::from_scalars(
        &DataType::Date32,
        &[
            ScalarValue::Date32(d_2024),
            ScalarValue::Null(DataType::Date32),
        ],
    )
    .unwrap();
    let flat_ts = Vector::from_scalars(
        &DataType::TimestampMicros,
        &[
            ScalarValue::TimestampMicros(ts_1969),
            ScalarValue::Null(DataType::TimestampMicros),
        ],
    )
    .unwrap();
    let yr_d = eval_extract_year(&flat_dates).unwrap();
    let yr_t = eval_extract_year(&flat_ts).unwrap();
    report.push_str(&format!(
        "extract_year date=[{:?}, {:?}] ts=[{:?}, {:?}]\n",
        yr_d.get_scalar(0),
        yr_d.get_scalar(1),
        yr_t.get_scalar(0),
        yr_t.get_scalar(1)
    ));
    assert_eq!(
        eval_extract_year(
            &Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap()
        )
        .unwrap_err()
        .code,
        ErrorCode::TypeMismatch
    );

    // 3. convert_string_case & eval_string_upper_lower(_with_active) across
    //    Constant/Flat/Dict/Null/Mask/Errors
    for (s, upper) in [
        ("abcXYZ", true),
        ("abcXYZ", false),
        ("pre-Straße-suf", true),
        ("PRE-ΟΣ-SUF", false),
        ("aΣb", false),
    ] {
        report.push_str(&format!(
            "case({s:?}, upper={upper}) => {:?}\n",
            convert_string_case(s, upper).unwrap()
        ));
    }
    let mask = Bitmap::from_bools(&[true, false, true, true]);
    let const_str = Vector::new_constant(ScalarValue::Utf8("ab-É-cd".into()), 4);
    let c_up = eval_string_upper_lower_with_active(&const_str, true, Some(&mask)).unwrap();
    assert_eq!(c_up.get_scalar(0), ScalarValue::Utf8("AB-É-CD".into()));
    assert!(c_up.is_null(1));
    assert!(
        eval_string_upper_lower_with_active(&Vector::new_null(DataType::Utf8, 2), true, None)
            .unwrap()
            .is_null(0)
    );
    assert!(
        eval_string_upper_lower_with_active(&const_str, true, Some(&Bitmap::new_all_unset(4)))
            .unwrap()
            .is_null(0)
    );
    assert_eq!(
        eval_string_upper_lower(&Vector::new_constant(ScalarValue::Int32(1), 2), true)
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        eval_string_upper_lower(
            &Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap(),
            true
        )
        .unwrap_err()
        .code,
        ErrorCode::TypeMismatch
    );
    let str_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("hi".into()),
            ScalarValue::Utf8("long_out_of_line_Σ_text".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let str_dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(str_vals.to_flat()),
        indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 1]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, true])),
    });
    let dict_lo = eval_string_upper_lower_with_active(&str_dict, false, Some(&mask)).unwrap();
    assert_eq!(dict_lo.get_scalar(0), ScalarValue::Utf8("hi".into()));
    assert!(dict_lo.is_null(1) && dict_lo.is_null(2));
    assert_eq!(
        dict_lo.get_scalar(3),
        ScalarValue::Utf8("long_out_of_line_σ_text".into())
    );

    // 4. eval_string_length(_with_active) & eval_octet_length across Constant/Flat/Dict Utf8 &
    //    Binary & Errors
    let const_bin = Vector::new_constant(ScalarValue::Binary(vec![1, 2, 3, 4]), 4);
    assert_eq!(
        eval_octet_length(&const_bin, Some(&mask))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Int32(4)
    );
    assert_eq!(
        eval_string_length(&const_bin).unwrap_err().code,
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        eval_string_length_with_active(&const_str, Some(&mask))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Int32(7)
    );
    assert_eq!(
        eval_octet_length(&const_str, Some(&mask))
            .unwrap()
            .get_scalar(0),
        ScalarValue::Int32(8)
    );
    assert!(
        eval_string_length(&Vector::new_null(DataType::Utf8, 2))
            .unwrap()
            .is_null(0)
    );
    assert!(
        eval_octet_length(&const_str, Some(&Bitmap::new_all_unset(4)))
            .unwrap()
            .is_null(0)
    );

    let flat_bin = Vector::from_scalars(
        &DataType::Binary,
        &[
            ScalarValue::Binary(vec![1, 2, 3]),
            ScalarValue::Null(DataType::Binary),
            ScalarValue::Binary(vec![]),
        ],
    )
    .unwrap();
    let bin_oct = eval_octet_length(&flat_bin, None).unwrap();
    let dict_len = eval_string_length_with_active(&str_dict, Some(&mask)).unwrap();
    let dict_oct = eval_octet_length(&str_dict, Some(&mask)).unwrap();
    let dict_bin = Vector::Dictionary(DictionaryVector {
        values: Arc::new(flat_bin.to_flat()),
        indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
    });
    let dict_bin_oct = eval_octet_length(&dict_bin, Some(&mask)).unwrap();
    assert_eq!(
        eval_string_length(&dict_bin).unwrap_err().code,
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        eval_string_length(&flat_bin).unwrap_err().code,
        ErrorCode::TypeMismatch
    );
    report.push_str(&format!(
        "lengths: flat_bin_oct=[{:?},{:?},{:?}] dict_len=[{:?},{:?},{:?},{:?}] dict_oct=[{:?},{:?},{:?},{:?}] dict_bin_oct=[{:?},{:?},{:?},{:?}]\n",
        bin_oct.get_scalar(0),
        bin_oct.get_scalar(1),
        bin_oct.get_scalar(2),
        dict_len.get_scalar(0),
        dict_len.get_scalar(1),
        dict_len.get_scalar(2),
        dict_len.get_scalar(3),
        dict_oct.get_scalar(0),
        dict_oct.get_scalar(1),
        dict_oct.get_scalar(2),
        dict_oct.get_scalar(3),
        dict_bin_oct.get_scalar(0),
        dict_bin_oct.get_scalar(1),
        dict_bin_oct.get_scalar(2),
        dict_bin_oct.get_scalar(3),
    ));

    insta::assert_snapshot!("kernels_unary_extract_case_and_length", report);
}

#[test]
fn sparse_all_null_active_lanes_still_reject_unsupported_binary_ops() {
    let reg = goose_function::FuncRegistry::get();
    let sparse_sel = goose_vector::SelectivityVector::from_sorted_u32_indices(4, &[1]);

    for (dt, lhs, rhs, op) in [
        (
            DataType::Float64,
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(1.0),
                    ScalarValue::Float64(1.0),
                    ScalarValue::Float64(1.0),
                    ScalarValue::Float64(1.0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(-0.0),
                    ScalarValue::Null(DataType::Float64),
                    ScalarValue::Float64(-0.0),
                    ScalarValue::Float64(1.0),
                ],
            )
            .unwrap(),
            BinaryOp::IntDiv,
        ),
        (
            DataType::Float32,
            Vector::from_scalars(
                &DataType::Float32,
                &[
                    ScalarValue::Float32(1.0),
                    ScalarValue::Null(DataType::Float32),
                    ScalarValue::Float32(2.0),
                    ScalarValue::Float32(3.0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float32,
                &[
                    ScalarValue::Float32(1.0),
                    ScalarValue::Null(DataType::Float32),
                    ScalarValue::Float32(2.0),
                    ScalarValue::Float32(3.0),
                ],
            )
            .unwrap(),
            BinaryOp::IntDiv,
        ),
        (
            DataType::Float64,
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(1.0),
                    ScalarValue::Null(DataType::Float64),
                    ScalarValue::Float64(2.0),
                    ScalarValue::Float64(3.0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(1.0),
                    ScalarValue::Float64(2.0),
                    ScalarValue::Float64(3.0),
                    ScalarValue::Float64(4.0),
                ],
            )
            .unwrap(),
            BinaryOp::BitAnd,
        ),
    ] {
        let err = reg
            .eval_binary(op, &lhs, &rhs, Some(&sparse_sel), &dt)
            .expect_err("unsupported operator must fail even when sparse active lanes are NULL");
        assert_eq!(err.code, ErrorCode::TypeMismatch);
    }
}

#[test]
fn float_arithmetic_canonicalizes_nan_and_preserves_signed_zero() {
    use goose_function::FuncRegistry;
    use goose_ir::Expr;
    use goose_ir::UnaryOp;

    let reg = FuncRegistry::get();
    let neg_nan64 = f64::from_bits(0xfff8_0000_0000_0000);
    let pos_nan64 = f64::NAN;
    let payload_nan64 = f64::from_bits(0xfff8_0000_0000_0042);
    let neg_nan32 = f32::from_bits(0xffc0_0000);
    let pos_nan32 = f32::NAN;
    assert_ne!(neg_nan64.to_bits(), pos_nan64.to_bits());
    assert_ne!(neg_nan32.to_bits(), pos_nan32.to_bits());

    // 1. Exact repro of `(-NaN) * NaN`: ConstEval and vectorized evaluation must match bit-for-bit.
    let expr = Expr::BinaryExpr {
        left: Box::new(Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(Expr::Literal(ScalarValue::Float64(pos_nan64))),
            data_type: DataType::Float64,
        }),
        op: BinaryOp::Mul,
        right: Box::new(Expr::Literal(ScalarValue::Float64(pos_nan64))),
        data_type: DataType::Float64,
    };
    let ScalarValue::Float64(folded) = reg.eval_constant_expr(&expr).unwrap() else {
        panic!("expected Float64");
    };
    assert_eq!(folded.to_bits(), pos_nan64.to_bits());

    // 2. All binary float ops (dense flat, constant, sparse) canonicalize NaN across f64 & f32.
    let flat_l64 = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(neg_nan64),
            ScalarValue::Float64(pos_nan64),
            ScalarValue::Float64(payload_nan64),
            ScalarValue::Float64(-0.0),
        ],
    )
    .unwrap();
    let flat_r64 = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(pos_nan64),
            ScalarValue::Float64(neg_nan64),
            ScalarValue::Float64(1.0),
            ScalarValue::Float64(1.0),
        ],
    )
    .unwrap();
    let sparse_sel = SelectivityVector::from_sorted_u32_indices(4, &[0, 1, 2]);
    for op in [
        BinaryOp::Add,
        BinaryOp::Sub,
        BinaryOp::Mul,
        BinaryOp::Div,
        BinaryOp::Mod,
    ] {
        let dense = eval_binary(&flat_l64, op, &flat_r64).unwrap();
        let sparse = reg
            .eval_binary(
                op,
                &flat_l64,
                &flat_r64,
                Some(&sparse_sel),
                &DataType::Float64,
            )
            .unwrap();
        for i in 0..3 {
            let ScalarValue::Float64(dv) = dense.get_scalar(i) else {
                panic!("expected Float64");
            };
            let ScalarValue::Float64(sv) = sparse.get_scalar(i) else {
                panic!("expected Float64");
            };
            let const_res = eval_binary(
                &Vector::new_constant(flat_l64.get_scalar(i), 1),
                op,
                &Vector::new_constant(flat_r64.get_scalar(i), 1),
            )
            .unwrap();
            let ScalarValue::Float64(cv) = const_res.get_scalar(0) else {
                panic!("expected Float64");
            };
            assert_eq!(dv.to_bits(), pos_nan64.to_bits(), "dense op={op} row={i}");
            assert_eq!(sv.to_bits(), pos_nan64.to_bits(), "sparse op={op} row={i}");
            assert_eq!(cv.to_bits(), pos_nan64.to_bits(), "const op={op} row={i}");
        }
    }

    // 3. Unary `-` and `ABS` canonicalize NaN while preserving `-0.0` vs `+0.0`.
    let neg_flat = eval_unary_neg(&flat_l64).unwrap();
    let neg_const_zero =
        eval_unary_neg(&Vector::new_constant(ScalarValue::Float64(0.0), 1)).unwrap();
    let neg_const_nan =
        eval_unary_neg(&Vector::new_constant(ScalarValue::Float64(pos_nan64), 1)).unwrap();
    let ScalarValue::Float64(z_neg) = neg_const_zero.get_scalar(0) else {
        panic!("expected Float64");
    };
    assert_eq!(z_neg.to_bits(), (-0.0_f64).to_bits());
    let ScalarValue::Float64(nan_neg) = neg_const_nan.get_scalar(0) else {
        panic!("expected Float64");
    };
    assert_eq!(nan_neg.to_bits(), pos_nan64.to_bits());
    let ScalarValue::Float64(neg_zero_flipped) = neg_flat.get_scalar(3) else {
        panic!("expected Float64");
    };
    assert_eq!(neg_zero_flipped.to_bits(), 0.0_f64.to_bits());
    let abs_flat = eval_abs(&flat_l64).unwrap();
    for i in 0..3 {
        let ScalarValue::Float64(av) = abs_flat.get_scalar(i) else {
            panic!("expected Float64");
        };
        assert_eq!(av.to_bits(), pos_nan64.to_bits(), "abs row={i}");
    }
    let ScalarValue::Float64(abs_neg_zero) = abs_flat.get_scalar(3) else {
        panic!("expected Float64");
    };
    assert_eq!(abs_neg_zero.to_bits(), 0.0_f64.to_bits());

    // 4. Signed zero preserved through multiplication (`-0.0 * 1.0 == -0.0`).
    let mul_res = eval_binary(&flat_l64, BinaryOp::Mul, &flat_r64).unwrap();
    let ScalarValue::Float64(m_zero) = mul_res.get_scalar(3) else {
        panic!("expected Float64");
    };
    assert_eq!(m_zero.to_bits(), (-0.0_f64).to_bits());

    // 5. Float32 parity (`-NaN * NaN` -> canonical `f32::NAN`, `-0.0` preserved).
    let flat_l32 =
        Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(neg_nan32)]).unwrap();
    let flat_r32 =
        Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(pos_nan32)]).unwrap();
    let ScalarValue::Float32(res32) = eval_binary(&flat_l32, BinaryOp::Mul, &flat_r32)
        .unwrap()
        .get_scalar(0)
    else {
        panic!("expected Float32");
    };
    assert_eq!(res32.to_bits(), pos_nan32.to_bits());
}

#[test]
fn decimal_float_arithmetic_canonicalizes_nan_and_preserves_signed_zero() {
    use goose_function::FuncRegistry;
    use goose_ir::Expr;

    let reg = FuncRegistry::get();
    let payload_nan = f64::from_bits(0xfff8_0000_0000_0042);
    let canon_nan_bits = f64::NAN.to_bits();
    let dec_dt = DataType::Decimal(10, 2);

    // Every (Decimal128 op Float64) case that produces NaN (including x86 `-NaN` from 0/0, 0*inf,
    // x%0, and arbitrary payload NaNs) must match bit-for-bit across ConstEval, Const-Const,
    // Flat-Const, Const-Flat, and Flat-Flat.
    let nan_cases = [
        (
            BinaryOp::Add,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(payload_nan),
        ),
        (
            BinaryOp::Sub,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(payload_nan),
        ),
        (
            BinaryOp::Mul,
            ScalarValue::Decimal128(0, 10, 2),
            ScalarValue::Float64(f64::INFINITY),
        ),
        (
            BinaryOp::Mul,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(payload_nan),
        ),
        (
            BinaryOp::Div,
            ScalarValue::Decimal128(0, 10, 2),
            ScalarValue::Float64(0.0),
        ),
        (
            BinaryOp::Div,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(payload_nan),
        ),
        (
            BinaryOp::Mod,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(0.0),
        ),
        (
            BinaryOp::Mod,
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Float64(payload_nan),
        ),
    ];
    for (op, lhs_sv, rhs_sv) in nan_cases {
        let expr = Expr::BinaryExpr {
            left: Box::new(Expr::Literal(lhs_sv.clone())),
            op,
            right: Box::new(Expr::Literal(rhs_sv.clone())),
            data_type: DataType::Float64,
        };
        let ScalarValue::Float64(ce) = reg.eval_constant_expr(&expr).unwrap() else {
            panic!("expected Float64 from ConstEval for {op}");
        };
        let c_lhs = Vector::new_constant(lhs_sv.clone(), 2);
        let c_rhs = Vector::new_constant(rhs_sv.clone(), 2);
        let f_lhs = Vector::from_scalars(&dec_dt, &[lhs_sv.clone(), lhs_sv]).unwrap();
        let f_rhs = Vector::from_scalars(&DataType::Float64, &[rhs_sv.clone(), rhs_sv]).unwrap();
        for (label, vec) in [
            ("const-const", eval_binary(&c_lhs, op, &c_rhs).unwrap()),
            ("flat-const", eval_binary(&f_lhs, op, &c_rhs).unwrap()),
            ("const-flat", eval_binary(&c_lhs, op, &f_rhs).unwrap()),
            ("flat-flat", eval_binary(&f_lhs, op, &f_rhs).unwrap()),
        ] {
            let ScalarValue::Float64(v) = vec.get_scalar(0) else {
                panic!("expected Float64 for {label} {op}");
            };
            assert_eq!(ce.to_bits(), canon_nan_bits, "ConstEval {op}");
            assert_eq!(v.to_bits(), canon_nan_bits, "{label} {op}");
        }
    }

    // Signed zero `-0.0` is preserved identically across ConstEval, Const-Const, Flat-Const,
    // Flat-Flat.
    let neg_zero_cases = [
        (
            BinaryOp::Mul,
            ScalarValue::Decimal128(0, 10, 2),
            ScalarValue::Float64(-1.0),
        ),
        (
            BinaryOp::Mul,
            ScalarValue::Decimal128(-100, 10, 2),
            ScalarValue::Float64(0.0),
        ),
        (
            BinaryOp::Div,
            ScalarValue::Decimal128(0, 10, 2),
            ScalarValue::Float64(-2.0),
        ),
    ];
    for (op, lhs_sv, rhs_sv) in neg_zero_cases {
        let expr = Expr::BinaryExpr {
            left: Box::new(Expr::Literal(lhs_sv.clone())),
            op,
            right: Box::new(Expr::Literal(rhs_sv.clone())),
            data_type: DataType::Float64,
        };
        let ScalarValue::Float64(ce) = reg.eval_constant_expr(&expr).unwrap() else {
            panic!("expected Float64");
        };
        let c_lhs = Vector::new_constant(lhs_sv.clone(), 2);
        let c_rhs = Vector::new_constant(rhs_sv.clone(), 2);
        let f_lhs = Vector::from_scalars(&dec_dt, &[lhs_sv.clone(), lhs_sv]).unwrap();
        let f_rhs = Vector::from_scalars(&DataType::Float64, &[rhs_sv.clone(), rhs_sv]).unwrap();
        assert_eq!(ce.to_bits(), (-0.0_f64).to_bits(), "ConstEval -0.0 {op}");
        for (label, vec) in [
            ("const-const", eval_binary(&c_lhs, op, &c_rhs).unwrap()),
            ("flat-const", eval_binary(&f_lhs, op, &c_rhs).unwrap()),
            ("flat-flat", eval_binary(&f_lhs, op, &f_rhs).unwrap()),
        ] {
            let ScalarValue::Float64(v) = vec.get_scalar(0) else {
                panic!("expected Float64");
            };
            assert_eq!(v.to_bits(), (-0.0_f64).to_bits(), "{label} -0.0 {op}");
        }
    }
}
