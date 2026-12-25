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

use goose_function::FuncRegistry;
use goose_function::eval_comparison;
use goose_function::hash_key_column;
use goose_function::hash_key_row;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue as S;
use goose_ir::ScalarValue::*;
use goose_vector::Vector;

fn next(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    *seed
}

#[test]
fn numeric_order_and_key_equivalence() {
    use std::cmp::Ordering::*;
    let n = 1_i64 << 53;
    let mut values = vec![
        Int64(i64::MIN),
        Float64(-2f64.powi(63)),
        UInt64(u64::MAX),
        Decimal128(i128::from(u64::MAX), 38, 0),
        Float64(2f64.powi(64)),
        Decimal128(1 << 64, 38, 0),
        Float64(f64::NEG_INFINITY),
        Float64(f64::INFINITY),
        Float32(f32::NAN),
        Float64(f64::from_bits(0xfff8_0000_0000_0001)),
        Int64(0),
        Float32(-0.0),
        Float64(0.0),
        Decimal128(0, 38, 38),
        Float64(f64::from_bits(1)),
        Decimal128(1, 38, 38),
        Float32(0.5),
        Decimal128(5 * 10i128.pow(37), 38, 38),
        Float64(0.5),
        Decimal128(1, 38, 1),
        Float64(0.1),
        Float64(2f64.powi(53)),
    ];
    for i in n - 1..=n + 1 {
        values.extend([Int64(i), UInt64(i as u64), Decimal128(i128::from(i), 38, 0)]);
    }
    let cmp = |a: &S, b: &S| a.sql_partial_cmp(b).unwrap();
    assert_eq!(cmp(&Decimal128(1, 38, 1), &Float64(0.1)), Less);
    assert_eq!(
        cmp(&Decimal128(5 * 10i128.pow(37) + 1, 38, 38), &Float64(0.5)),
        Greater
    );
    assert_eq!(cmp(&Int64(n + 1), &Float64(2f64.powi(53))), Greater);
    assert_eq!(
        goose_ir::types::cmp_integer_f64(i128::MAX, 2f64.powi(127)),
        Less
    );
    let mut seed = 0x7351;
    for _ in 0..32 {
        values.push(Float64(f64::from_bits(next(&mut seed))));
        values.push(Decimal128(
            i128::from(next(&mut seed) as i64),
            38,
            (next(&mut seed) % 39) as i8,
        ));
    }
    let hashes: Vec<_> = values
        .iter()
        .map(|v| hash_key_row(&[Vector::new_constant(v.clone(), 1)], 0))
        .collect();
    for (i, a) in values.iter().enumerate() {
        let column = Vector::from_scalars(&a.data_type(), std::slice::from_ref(a)).unwrap();
        let mut hash = [0];
        hash_key_column(&column, &mut hash, 0, 1);
        assert_eq!(hash[0], hashes[i]);
        for (j, b) in values.iter().enumerate() {
            let ab = cmp(a, b);
            assert_eq!(ab, cmp(b, a).reverse());
            if ab == Equal {
                assert_eq!(hashes[i], hashes[j], "{a:?} {b:?}");
                assert_eq!(goose_ir::hash::hash_value(a), goose_ir::hash::hash_value(b));
            }
            if ab != Greater {
                for c in &values {
                    if cmp(b, c) != Greater {
                        assert_ne!(cmp(a, c), Greater, "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
    }
}

#[test]
fn decimal_float_batches_preserve_adjacent_coefficients() {
    let above = Decimal128((1 << 53) + 1, 38, 0);
    let point = Vector::from_scalars(&DataType::Float64, &[Float64(2f64.powi(53))]).unwrap();
    assert!(
        goose_function::eval_between_selection(&point, &above, &Float64(f64::INFINITY), None)
            .unwrap()
            .is_empty_selection()
    );
    let mut seed = 824;
    let half = 5 * 10i128.pow(37);
    let rows: Vec<_> = (0..257)
        .map(|i| {
            if i % 11 == 0 {
                Null(DataType::Decimal(38, 38))
            } else {
                Decimal128(half + i128::from(next(&mut seed) % 3) - 1, 38, 38)
            }
        })
        .collect();
    let a = Vector::from_scalars(&DataType::Decimal(38, 38), &rows).unwrap();
    let b = Vector::new_constant(Float64(0.5), rows.len());
    for (op, ord) in [
        (BinaryOp::Eq, std::cmp::Ordering::Equal),
        (BinaryOp::Lt, std::cmp::Ordering::Less),
    ] {
        let result = eval_comparison(&a, op, &b).unwrap();
        for (i, v) in rows.iter().enumerate() {
            let expected = v
                .sql_partial_cmp(&Float64(0.5))
                .map_or(Null(DataType::Boolean), |o| Boolean(o == ord));
            assert_eq!(result.get_scalar(i), expected, "{v:?}");
        }
    }
}

#[test]
fn negative_timestamp_buckets() {
    assert!(
        goose_function::temporal::date_add(goose_ir::types::TemporalUnit::Day, 1, i128::MAX)
            .is_err()
    );
    let mut seed = 0x1970;
    let mut times = vec![-1, -999, -1000, -1001, -86_400_000_001];
    times.extend((0..256).map(|_| -(next(&mut seed) as i64).saturating_abs()));
    let input = Vector::from_scalars(
        &DataType::TimestampMicros,
        &times
            .iter()
            .copied()
            .map(TimestampMicros)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let reg = FuncRegistry::get();
    for (unit, width) in [
        ("millisecond", 1000),
        ("hour", 3_600_000_000),
        ("day", 86_400_000_000),
    ] {
        let name = Vector::new_constant(Utf8(unit.into()), times.len());
        let out = reg
            .eval_scalar(
                ScalarFunc::DateTrunc,
                &[&name, &input],
                None,
                &DataType::TimestampMicros,
                times.len(),
            )
            .unwrap();
        for (i, t) in times.iter().enumerate() {
            assert_eq!(out.get_scalar(i), TimestampMicros(t - t.rem_euclid(width)));
        }
    }
    for (unit, value) in [("year", 1969), ("month", 12), ("day", 31), ("hour", 23)] {
        let name = Vector::new_constant(Utf8(unit.into()), times.len());
        let out = reg
            .eval_scalar(
                ScalarFunc::DatePart,
                &[&name, &input],
                None,
                &DataType::Int64,
                times.len(),
            )
            .unwrap();
        assert_eq!(out.get_scalar(0), Int64(value));
    }
}

#[test]
fn parse_json_respects_partial_selectivity_on_variant_and_constant() {
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    let reg = FuncRegistry::get();
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let const_utf8 = Vector::new_constant(Utf8("{\"k\":1}".into()), 3);
    let parsed = reg
        .eval_scalar(
            ScalarFunc::ParseJson,
            &[&const_utf8],
            Some(&mask),
            &DataType::Variant,
            3,
        )
        .unwrap();
    assert!(!parsed.get_scalar(0).is_null());
    assert!(parsed.get_scalar(1).is_null());
    assert!(!parsed.get_scalar(2).is_null());

    let var_vec = reg
        .eval_scalar(
            ScalarFunc::ParseJson,
            &[&const_utf8],
            None,
            &DataType::Variant,
            3,
        )
        .unwrap();
    let masked_var = reg
        .eval_scalar(
            ScalarFunc::ParseJson,
            &[&var_vec],
            Some(&mask),
            &DataType::Variant,
            3,
        )
        .unwrap();
    assert!(!masked_var.get_scalar(0).is_null());
    assert!(masked_var.get_scalar(1).is_null());
    assert!(!masked_var.get_scalar(2).is_null());
}
