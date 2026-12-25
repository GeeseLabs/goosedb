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
use goose_function::kernels::try_cast_vector;
use goose_function::test_utils::cast_vector_with_active;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::Vector;

#[test]
fn flat_cast_matrix_agrees_with_scalar_conversions() {
    let samples = [
        ScalarValue::Int8(-100),
        ScalarValue::Int16(32_767),
        ScalarValue::Int32(-1),
        ScalarValue::Int64(i64::MAX),
        ScalarValue::UInt8(255),
        ScalarValue::UInt16(65_535),
        ScalarValue::UInt32(u32::MAX),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Boolean(true),
        ScalarValue::Float32(-0.0),
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Float64(18_446_744_073_709_551_616.0),
        ScalarValue::Decimal128(-1235, 7, 3),
        ScalarValue::Utf8("2026-11-27T00:00:00.000005Z".to_owned()),
        ScalarValue::Utf8(" 255 ".to_owned()),
        ScalarValue::Utf8(" -0.5 ".to_owned()),
        ScalarValue::Binary("Zürich".as_bytes().to_vec()),
        ScalarValue::Binary(vec![0xff]),
        ScalarValue::Date32(-1),
        ScalarValue::TimestampMicros(i64::MIN),
        ScalarValue::Variant(goose_ir::variant::parse_json("null").unwrap()),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"x":["é",1]}"#).unwrap()),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#""42""#).unwrap()),
    ];
    let destinations = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Boolean,
        DataType::Decimal(22, 3),
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Utf8,
        DataType::Binary,
        DataType::Variant,
    ];
    for source in samples {
        let input = Vector::from_scalars(
            &source.data_type(),
            &[source.clone(), ScalarValue::Null(source.data_type())],
        )
        .unwrap();
        for target in &destinations {
            let expected = source.cast_to(target);
            let actual = cast_vector(&input, target);
            match (&expected, actual) {
                (Ok(expected), Ok(actual)) => {
                    assert_eq!(&actual.get_scalar(0), expected, "{source:?} -> {target}")
                }
                (Err(expected), Err(actual)) => {
                    assert_eq!(actual.code, expected.code(), "{source:?} -> {target}")
                }
                (expected, actual) => {
                    panic!("{source:?} -> {target}: {expected:?} != {actual:?}")
                }
            }
            if goose_ir::is_cast_supported(&source.data_type(), target) {
                let actual = try_cast_vector(&input, target).unwrap();
                assert_eq!(
                    actual.get_scalar(0),
                    expected.unwrap_or_else(|_| ScalarValue::Null(target.clone()))
                );
                assert!(actual.is_null(1));
            } else {
                let err = try_cast_vector(&input, target).unwrap_err();
                assert_eq!(err.code, goose_ir::ErrorCode::TypeMismatch);
                let null_err = ScalarValue::Null(source.data_type())
                    .cast_to(target)
                    .unwrap_err();
                assert_eq!(null_err.code(), goose_ir::ErrorCode::TypeMismatch);
            }
        }
    }
}

#[test]
fn integer_decimal_widening_preserves_extremes_and_masked_nulls() {
    let dt = DataType::UInt64;
    let src = Vector::from_scalars(
        &dt,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::Null(dt.clone()),
            ScalarValue::UInt64(1),
        ],
    )
    .unwrap();
    let mask = Bitmap::from_bools(&[true, true, false]);
    let target = DataType::Decimal(38, 18);
    let out = cast_vector_with_active(&src, Some(&mask), &target, false).unwrap();
    assert_eq!(
        out.get_scalar(0),
        ScalarValue::UInt64(u64::MAX).cast_to(&target).unwrap()
    );
    assert!(out.is_null(1) && out.is_null(2));

    let signed = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i64::MIN)]).unwrap();
    let target = DataType::Decimal(38, 19);
    assert_eq!(
        cast_vector(&signed, &target).unwrap().get_scalar(0),
        ScalarValue::Int64(i64::MIN).cast_to(&target).unwrap()
    );
    let narrow = DataType::Decimal(38, 20);
    assert!(cast_vector(&signed, &narrow).is_err());
    assert!(try_cast_vector(&signed, &narrow).unwrap().is_null(0));
}

#[test]
fn dictionary_cast_ignores_unused_codes_and_preserves_row_errors() {
    let values = ["invalid", "42", "999999", "-8"].map(|s| ScalarValue::Utf8(s.into()));
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(&DataType::Utf8, &values)
                .unwrap()
                .to_flat(),
        ),
        indices: AlignedBuffer::from_slice(&[2, 1, 3, 0, 1, 3]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
    });
    let mask = Bitmap::from_bools(&[false, true, true, true, true, true]);
    let result = cast_vector_with_active(&dict, Some(&mask), &DataType::Int8, false).unwrap();
    assert!(matches!(result, Vector::Dictionary(_)));
    assert!(result.is_null(0) && result.is_null(3));
    assert_eq!(result.get_scalar(1), ScalarValue::Int8(42));
    assert_eq!(result.get_scalar(5), ScalarValue::Int8(-8));
    let flat = Vector::Flat(dict.to_flat());
    assert_eq!(
        cast_vector(&dict, &DataType::Int8).unwrap_err().code,
        cast_vector(&flat, &DataType::Int8).unwrap_err().code
    );
}

#[test]
fn masked_float_and_text_casts_skip_inactive_failures() {
    let mask = Bitmap::from_bools(&[false, false, true, false]);
    let target = DataType::Int64;
    let float = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(1e30),
            ScalarValue::Float64(-1.75),
            ScalarValue::Float64(f64::INFINITY),
        ],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(float.to_flat()),
        indices: AlignedBuffer::from_slice(&[1u32, 0, 2, 3]),
        nulls: None,
    });
    for vec in [float, dict] {
        let result = cast_vector_with_active(&vec, Some(&mask), &target, false).unwrap();
        assert_eq!(result.get_scalar(2), ScalarValue::Int64(-2));
        assert!([0, 1, 3].iter().all(|&i| result.is_null(i)));
    }
    let text = Vector::new_constant(ScalarValue::Utf8("not numeric".to_owned()), 4);
    assert!(
        cast_vector_with_active(&text, Some(&Bitmap::new_all_unset(4)), &target, false)
            .unwrap()
            .is_null(2)
    );
    assert!(
        cast_vector_with_active(&text, Some(&mask), &target, true)
            .unwrap()
            .is_null(2)
    );
}

#[test]
fn masking_composes_validity_without_decoding_dictionary_payloads() {
    let ty = DataType::Decimal(14, 3);
    let value = ScalarValue::Decimal128(174, 14, 3);
    let null = ScalarValue::Null(ty.clone());
    let flat = Vector::from_scalars(&ty, &[value.clone(), null.clone()]).unwrap();
    let dict = |values, indices: &[u32], valid: &[bool]| {
        Vector::from_dictionary(
            AlignedBuffer::from_slice(indices),
            values,
            Some(Bitmap::from_bools(valid)),
        )
        .unwrap()
    };
    let inner = dict(flat, &[0, 0, 1], &[true, false, true]);
    let input = dict(inner, &[0, 1, 2, 0, 0], &[true, true, true, false, true]);
    let mask = Bitmap::from_bools(&[true, true, true, true, false]);
    let result = cast_vector_with_active(&input, Some(&mask), &ty, false).unwrap();
    let (Vector::Dictionary(before), Vector::Dictionary(after)) = (&input, &result) else {
        panic!("an identity cast should retain the dictionary encoding");
    };
    assert!(Arc::ptr_eq(&before.values, &after.values));
    assert_eq!(before.indices.as_ptr(), after.indices.as_ptr());
    for v in [result.clone(), Vector::Flat(result.to_flat())] {
        assert_eq!(v.data_type(), ty);
        assert_eq!(v.get_scalar(0), value);
        assert!((1..5).all(|row| v.get_scalar(row) == null));
    }

    let broadcast = Vector::new_constant(value.clone(), 5);
    for v in [broadcast.clone(), Vector::Flat(broadcast.to_flat())] {
        let masked = v.clone().with_active_rows(Some(&mask)).unwrap();
        assert_eq!(masked.get_scalar(0), value);
        assert_eq!(masked.get_scalar(4), null);
        assert_eq!(
            v.clone()
                .with_active_rows(Some(&Bitmap::new_all_unset(5)))
                .unwrap()
                .get_scalar(0),
            null
        );
        assert_eq!(
            v.clone()
                .with_active_rows(Some(&Bitmap::new_all_set(5)))
                .unwrap()
                .get_scalar(4),
            value
        );
        assert!(v.with_active_rows(Some(&Bitmap::new_all_set(4))).is_err());
    }
}

#[test]
fn decimal_to_float_single_exact_rounding_across_scales_and_halfway_ties() {
    // 1. Classic double-rounding trap: 0.4999999999999999900000000 (scale=25) must round to 0.5 in
    //    a single IEEE-754 rounding step rather than 0.4999999999999999.
    let v = 4_999_999_999_999_999_900_000_000i128;
    let d = ScalarValue::Decimal128(v, 38, 25);
    assert_eq!(
        d.cast_to(&DataType::Float64).unwrap(),
        ScalarValue::Float64(0.5)
    );
    let vec = Vector::from_scalars(
        &DataType::Decimal(38, 25),
        &[d.clone(), ScalarValue::Decimal128(-v, 38, 25)],
    )
    .unwrap();
    let out64 = cast_vector(&vec, &DataType::Float64).unwrap();
    assert_eq!(out64.get_scalar(0), ScalarValue::Float64(0.5));
    assert_eq!(out64.get_scalar(1), ScalarValue::Float64(-0.5));

    // 2. Float32 must not double-round through Float64. 16_777_217.5 is 2^24 + 1 + 0.5 -> rounds to
    //    even 2^24 + 2 = 16_777_218.0f32, while 16_777_217.0000001 (> 2^24 + 1) rounds to
    //    16_777_218.0f32 and 0.49999998509883880615234375 (exact midpoint between 0.5 - 1 ULP_f32
    //    and 0.5) rounds to even 0.5f32.
    let f32_cases: &[(i128, u8, i8, f32)] = &[
        (167_772_175, 10, 1, 16_777_218.0f32),
        (167_772_185, 10, 1, 16_777_218.0f32),
        (167_772_195, 10, 1, 16_777_220.0f32),
        (49_999_998_509_883_880_615_234_375_i128, 38, 26, 0.5f32),
        // Below midpoint by 1e-26 -> rounds down to 0.5 - 2^-25
        (
            49_999_998_509_883_880_615_234_374_i128,
            38,
            26,
            f32::from_bits(0.5f32.to_bits() - 1),
        ),
    ];
    for &(coeff, p, s, expected) in f32_cases {
        let dec = ScalarValue::Decimal128(coeff, p, s);
        let ScalarValue::Float32(got_scalar) = dec.cast_to(&DataType::Float32).unwrap() else {
            panic!("expected Float32");
        };
        assert_eq!(
            got_scalar.to_bits(),
            expected.to_bits(),
            "scalar f32 coeff={coeff} s={s}"
        );
        let v = Vector::from_scalars(&DataType::Decimal(p, s), &[dec]).unwrap();
        let ScalarValue::Float32(got_vec) =
            cast_vector(&v, &DataType::Float32).unwrap().get_scalar(0)
        else {
            panic!("expected Float32");
        };
        assert_eq!(
            got_vec.to_bits(),
            expected.to_bits(),
            "vector f32 coeff={coeff} s={s}"
        );
    }

    // 3. Exact agreement with decimal string parsing across every scale 0..=38, including trailing
    //    zeros, large coefficients (> 2^53), negative values, and zero.
    for scale in 0..=38i8 {
        let max_digits = 38 - scale as u32;
        let samples: Vec<i128> = [
            0,
            1,
            -1,
            5,
            10i128.pow((scale as u32).min(18)),
            // 17+ significant digits with trailing zeros up to scale
            if scale >= 17 {
                49_999_999_999_999_999_i128 * 10i128.pow((scale - 17) as u32)
            } else {
                9_007_199_254_740_993i128 // 2^53 + 1
            },
            if max_digits >= 2 {
                -12_345_678_901_234_567i128
            } else {
                -9_007_199_254_740_995i128
            },
        ]
        .into_iter()
        .filter(|c| c.unsigned_abs() < 10u128.pow(38))
        .collect();
        let scalars: Vec<ScalarValue> = samples
            .iter()
            .map(|&c| ScalarValue::Decimal128(c, 38, scale))
            .collect();
        let vec = Vector::from_scalars(&DataType::Decimal(38, scale), &scalars).unwrap();
        let out64 = cast_vector(&vec, &DataType::Float64).unwrap();
        let out32 = cast_vector(&vec, &DataType::Float32).unwrap();
        for (idx, &coeff) in samples.iter().enumerate() {
            let text = goose_ir::decimal::format(coeff, scale);
            let exp64: f64 = text.parse().unwrap();
            let exp32: f32 = text.parse().unwrap();
            let ScalarValue::Float64(got64) = out64.get_scalar(idx) else {
                panic!("expected Float64");
            };
            let ScalarValue::Float32(got32) = out32.get_scalar(idx) else {
                panic!("expected Float32");
            };
            assert_eq!(
                got64.to_bits(),
                exp64.to_bits(),
                "f64 scale={scale} text={text}"
            );
            assert_eq!(
                got32.to_bits(),
                exp32.to_bits(),
                "f32 scale={scale} text={text}"
            );
            let ScalarValue::Float64(sc64) = scalars[idx].cast_to(&DataType::Float64).unwrap()
            else {
                panic!("expected Float64");
            };
            let ScalarValue::Float32(sc32) = scalars[idx].cast_to(&DataType::Float32).unwrap()
            else {
                panic!("expected Float32");
            };
            assert_eq!(
                sc64.to_bits(),
                exp64.to_bits(),
                "scalar f64 scale={scale} text={text}"
            );
            assert_eq!(
                sc32.to_bits(),
                exp32.to_bits(),
                "scalar f32 scale={scale} text={text}"
            );
        }
    }
}
