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

//! Every cast has one meaning across scalars, vectors of any encoding, and `Variant` values.

use std::sync::Arc;

use goose_function::kernels::cast_vector;
use goose_function::test_utils::cast_vector_with_active;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::is_cast_supported;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::Vector;

fn types() -> Vec<DataType> {
    vec![
        DataType::Null,
        DataType::Boolean,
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
        DataType::Decimal(5, 2),
        DataType::Decimal(38, 0),
        DataType::Decimal(38, 18),
        DataType::Utf8,
        DataType::Binary,
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Variant,
    ]
}

/// Boundary and adversarial values of one type.
fn corpus(dt: &DataType) -> Vec<ScalarValue> {
    let mut values = match dt {
        DataType::Boolean => vec![false.into(), true.into()],
        DataType::Float32 => [
            0.0,
            -0.0,
            1.1,
            -0.1,
            0.5,
            1.5,
            -2.5,
            16_777_217.0,
            1e-10,
            f32::MIN_POSITIVE,
            f32::MAX,
            f32::MIN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::NAN,
        ]
        .map(ScalarValue::from)
        .to_vec(),
        DataType::Float64 => [
            0.0,
            -0.0,
            0.1,
            -1.1,
            1.5,
            f64::from(1.1f32),
            9_007_199_254_740_993.0,
            9_223_372_036_854_775_808.0,
            18_446_744_073_709_551_616.0,
            1e-320,
            1e38,
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ]
        .map(ScalarValue::from)
        .to_vec(),
        DataType::Decimal(p, s) => {
            let max = 10i128.pow(u32::from(*p)) - 1;
            [0, 1, -1, 50, 150, -12_345, max, -max]
                .into_iter()
                .map(|v| ScalarValue::Decimal128(v, *p, *s))
                .collect()
        }
        DataType::Utf8 => [
            "",
            " ",
            "0",
            " 42 ",
            "+7",
            "-1",
            "255",
            "1700000000",
            "9223372036854775808",
            "18446744073709551616",
            "0.1",
            " -0.5 ",
            "1e3",
            "1.1",
            "NaN",
            "inf",
            "-Infinity",
            "true",
            " F ",
            "null",
            "2024-02-29",
            "2023-02-29",
            "1969-12-31 23:59:59.999999",
            "2026-11-27T00:00:00Z",
            "\\x00ff",
            "\\x0",
            "Z\u{fc}rich",
        ]
        .map(ScalarValue::from)
        .to_vec(),
        DataType::Binary => [
            &b""[..],
            b"42",
            b"text",
            "Z\u{fc}rich".as_bytes(),
            &[0x00],
            &[0xff, 0xfe],
            &[0xed, 0xa0, 0x80],
        ]
        .map(|bytes| ScalarValue::Binary(bytes.to_vec()))
        .to_vec(),
        DataType::Date32 => [i32::MIN, -719_163, -1, 0, 1, 19_000, i32::MAX]
            .map(ScalarValue::Date32)
            .to_vec(),
        DataType::TimestampMicros => [
            i64::MIN,
            -1,
            0,
            1,
            86_400_000_000,
            1_700_000_000_123_456,
            i64::MAX,
        ]
        .map(ScalarValue::TimestampMicros)
        .to_vec(),
        DataType::Variant => [
            "null",
            "true",
            "7",
            "-0.0",
            "0.1",
            r#""42""#,
            r#""1700000000""#,
            "[1,\"a\"]",
            "{\"k\":1.5}",
        ]
        .map(|json| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap()))
        .to_vec(),
        integer if integer.is_integer() => [
            i128::from(i64::MIN),
            i128::from(i32::MIN),
            -129,
            -1,
            0,
            1,
            127,
            255,
            65_536,
            i128::from(i32::MAX),
            i128::from(i64::MAX),
            i128::from(u64::MAX),
        ]
        .into_iter()
        .filter_map(|v| ScalarValue::from_integer(v, integer).ok())
        .collect(),
        _ => Vec::new(),
    };
    values.push(ScalarValue::Null(dt.clone()));
    values
}

/// Scalar equality folds `-0.0` into `0.0`; the debug text also tells their signs apart.
#[track_caller]
fn assert_same(actual: &ScalarValue, expected: &ScalarValue, label: &str) {
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{label}");
}

type Outcome = Result<ScalarValue, ErrorCode>;

#[track_caller]
fn assert_outcome(actual: &Outcome, expected: &Outcome, label: &str) {
    match (actual, expected) {
        (Ok(actual), Ok(expected)) => assert_same(actual, expected, label),
        (Err(actual), Err(expected)) => assert_eq!(actual, expected, "{label}"),
        _ => panic!("{label}: {actual:?} != {expected:?}"),
    }
}

fn scalar_cast(value: &ScalarValue, target: &DataType) -> Outcome {
    value.cast_to(target).map_err(|error| error.code())
}

/// The same value behind each physical encoding, with an unselected or null neighbor.
fn encodings(value: &ScalarValue) -> Vec<Vector> {
    let dt = value.data_type();
    let flat = Vector::from_scalars(&dt, &[value.clone(), ScalarValue::Null(dt.clone())]).unwrap();
    let entries = flat.to_flat();
    vec![
        flat,
        Vector::new_constant(value.clone(), 2),
        Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 0, 1, 0]),
            values: Arc::new(entries),
            nulls: None,
        }),
    ]
}

fn check_vectors(value: &ScalarValue, target: &DataType) {
    let source = value.data_type();
    let expected = scalar_cast(value, target);
    let tried = expected
        .clone()
        .unwrap_or_else(|_| ScalarValue::Null(target.clone()));
    for vector in encodings(value) {
        let label = format!("CAST({value:?} AS {target}) over {vector:?}");
        let cast = cast_vector_with_active(&vector, None, target, false)
            .map(|out| out.get_scalar(0))
            .map_err(|error| error.code);
        assert_outcome(&cast, &expected, &label);
        let tried_vector = cast_vector_with_active(&vector, None, target, true);
        if is_cast_supported(&source, target) {
            assert_same(&tried_vector.unwrap().get_scalar(0), &tried, &label);
        } else {
            assert_eq!(
                tried_vector.unwrap_err().code,
                ErrorCode::TypeMismatch,
                "{label}"
            );
        }
        // An unselected row never raises its conversion error.
        let mask = Bitmap::from_bools(&vec![false; vector.len()]);
        if is_cast_supported(&source, target) {
            let masked = cast_vector_with_active(&vector, Some(&mask), target, false).unwrap();
            assert!(masked.get_scalar(0).is_null(), "{label}");
        }
    }
}

fn check_through_variant(value: &ScalarValue, target: &DataType) {
    let source = value.data_type();
    if *target == DataType::Variant || source == DataType::Variant {
        return;
    }
    // A Variant has one canonical binary floating-point domain (Float64) and stores positive
    // zero for either sign, so Float32 -> Variant widens losslessly to f64::from(v).
    let stored = match value {
        ScalarValue::Float32(v) => ScalarValue::Float64(f64::from(*v) + 0.0),
        ScalarValue::Float64(v) => ScalarValue::Float64(v + 0.0),
        other => other.clone(),
    };
    // It also keeps signedness but not width, so narrow signed integers gain the BIGINT casts.
    let widened = match stored.as_integer() {
        Some(v) if source.is_signed_integer() => {
            ScalarValue::from_integer(v, &DataType::Int64).unwrap()
        }
        _ => stored.clone(),
    };
    // A Variant casts Binary to text via its canonical display_text() bare lowercase hex form
    // so `v ->> p`, `VARIANT_GET_STR(v, p)`, `CAST(v -> p AS VARCHAR)`, and JSON/Parquet
    // materialization all agree. Direct typed `CAST(BLOB AS VARCHAR)` decodes UTF-8 instead.
    let direct = if matches!(value, ScalarValue::Binary(_)) && *target == DataType::Utf8 {
        let variant = value.cast_to(&DataType::Variant).unwrap();
        let ScalarValue::Variant(v) = &variant else {
            unreachable!()
        };
        Ok(ScalarValue::Utf8(
            v.as_ref().to_display_string().unwrap_or_default(),
        ))
    } else if is_cast_supported(&source, target) {
        scalar_cast(&stored, target)
    } else {
        scalar_cast(&widened, target)
    };
    let label = format!("CAST(CAST({value:?} AS VARIANT) AS {target})");
    if value.is_null() {
        // The pair may be unsupported directly, but a JSON null casts to any type.
        let variant = value.cast_to(&DataType::Variant).unwrap();
        assert!(variant.cast_to(target).unwrap().is_null(), "{label}");
        return;
    }
    let variant = value.cast_to(&DataType::Variant).unwrap();
    assert_outcome(&scalar_cast(&variant, target), &direct, &label);

    let flat = Vector::from_scalars(&source, std::slice::from_ref(value)).unwrap();
    let encoded = cast_vector(&flat, &DataType::Variant).unwrap();
    assert_same(&encoded.get_scalar(0), &variant, &label);
    let decoded = cast_vector(&encoded, target)
        .map(|out| out.get_scalar(0))
        .map_err(|error| error.code);
    assert_outcome(&decoded, &direct, &label);
    let tried = cast_vector_with_active(&encoded, None, target, true).unwrap();
    let expected = direct.unwrap_or_else(|_| ScalarValue::Null(target.clone()));
    assert_same(&tried.get_scalar(0), &expected, &label);
}

#[test]
fn binary_float_decimal_coefficients_match_across_encodings() {
    for (value, scale, expected) in [
        (ScalarValue::Float64(2f64.powi(63)), 0, 1i128 << 63),
        (ScalarValue::Float32(0.1), 18, 100_000_001_490_116_119),
        (ScalarValue::Float64(-2.675), 2, -267),
    ] {
        let target = DataType::Decimal(38, scale);
        assert_eq!(
            value.cast_to(&target),
            Ok(ScalarValue::Decimal128(expected, 38, scale))
        );
        check_vectors(&value, &target);
        check_through_variant(&value, &target);
    }
}

#[test]
fn every_type_pair_agrees_across_scalars_vectors_and_variants() {
    let types = types();
    let mut supported = 0;
    for source in &types {
        for value in corpus(source) {
            for target in &types {
                check_vectors(&value, target);
                check_through_variant(&value, target);
                supported += usize::from(is_cast_supported(source, target));
            }
        }
    }
    assert!(
        supported > 2_000,
        "only {supported} supported casts were compared"
    );
}

/// SplitMix64, enough for reproducible inputs without a dependency.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Magnitudes spread over all bit widths rather than clustering near the maximum.
    fn wide(&mut self) -> i128 {
        let bits = self.next() % 128;
        let raw = (i128::from(self.next()) << 64) | i128::from(self.next());
        raw >> bits
    }

    fn text(&mut self) -> String {
        const PIECES: [&str; 14] = [
            "0", "1", "9", "42", ".", "-", "+", "e", " ", ":", "T", "2024-01-", "true", "\u{e9}",
        ];
        (0..self.next() % 6)
            .map(|_| PIECES[(self.next() % PIECES.len() as u64) as usize])
            .collect()
    }

    fn value(&mut self, dt: &DataType) -> ScalarValue {
        match dt {
            DataType::Boolean => (self.next().is_multiple_of(2)).into(),
            DataType::Float32 => f32::from_bits(self.next() as u32).into(),
            DataType::Float64 if self.next().is_multiple_of(2) => (self.wide() as f64 / 8.0).into(),
            DataType::Float64 => f64::from_bits(self.next()).into(),
            DataType::Decimal(p, s) => {
                ScalarValue::Decimal128(self.wide() % 10i128.pow(u32::from(*p)), *p, *s)
            }
            DataType::Utf8 => self.text().into(),
            DataType::Binary if self.next().is_multiple_of(2) => {
                ScalarValue::Binary(self.next().to_le_bytes()[..3].to_vec())
            }
            DataType::Binary => ScalarValue::Binary(self.text().into_bytes()),
            DataType::Date32 => ScalarValue::Date32(self.next() as i32),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(self.wide() as i64),
            DataType::Variant => {
                let inner = self.next() as usize % 10 + 1;
                self.value(&types()[inner])
                    .cast_to(&DataType::Variant)
                    .unwrap()
            }
            DataType::Null => ScalarValue::Null(DataType::Null),
            integer => {
                let (min, max) = if integer.is_signed_integer() {
                    let bits = integer.integer_bits().unwrap() - 1;
                    (-(1i128 << bits), (1i128 << bits) - 1)
                } else {
                    (0, (1i128 << integer.integer_bits().unwrap()) - 1)
                };
                let v = min + self.wide().rem_euclid(max - min + 1);
                ScalarValue::from_integer(v, integer).unwrap()
            }
        }
    }
}

#[test]
fn random_values_agree_across_scalars_vectors_and_variants() {
    let types = types();
    let mut random = Random(0x6005_eca5_7000_0001);
    for _ in 0..200 {
        for source in &types {
            let value = random.value(source);
            for target in &types {
                check_vectors(&value, target);
                check_through_variant(&value, target);
            }
        }
    }
}

fn through_variant(value: ScalarValue, target: DataType) -> Outcome {
    let variant = value.cast_to(&DataType::Variant).unwrap();
    scalar_cast(&variant, &target)
}

#[test]
fn variant_floats_widen_f32_to_canonical_f64() {
    let text = |value: ScalarValue| through_variant(value, DataType::Utf8).unwrap().to_string();
    // Float32 widens losslessly to Variant's single Float(f64) domain so JSON/Parquet
    // materialization and in-memory evaluation always agree.
    assert_eq!(text(1.1f32.into()), text(f64::from(1.1f32).into()));
    assert_eq!(text(1.1f64.into()), "1.1");
    let decimal = |value: ScalarValue| through_variant(value, DataType::Decimal(20, 12)).unwrap();
    assert_eq!(decimal(1.1f32.into()), decimal(f64::from(1.1f32).into()));
    assert_eq!(
        through_variant(1.1f32.into(), DataType::Float32).unwrap(),
        ScalarValue::Float32(1.1f32)
    );
}

#[test]
fn variant_binary_casts_to_text_as_hex_matching_display_text() {
    let valid = ScalarValue::Binary(b"hi".to_vec());
    // Typed Binary -> Utf8 decodes UTF-8, while Variant -> Utf8 uses display_text() bare hex so
    // `v ->> p`, `VARIANT_GET_STR`, `CAST(v AS VARCHAR)`, and Parquet materialization agree.
    assert_same(
        &scalar_cast(&valid, &DataType::Utf8).unwrap(),
        &"hi".into(),
        "direct typed Binary -> Utf8",
    );
    assert_same(
        &through_variant(valid, DataType::Utf8).unwrap(),
        &"6869".into(),
        "variant Binary -> Utf8 hex",
    );
    let invalid = ScalarValue::Binary(vec![0xff]);
    assert_eq!(
        scalar_cast(&invalid, &DataType::Utf8),
        Err(ErrorCode::TypeMismatch)
    );
    assert_same(
        &through_variant(invalid, DataType::Utf8).unwrap(),
        &"ff".into(),
        "variant non-UTF-8 Binary -> Utf8 hex",
    );
}

#[test]
fn variant_strings_and_integers_follow_the_typed_temporal_casts() {
    let digits = || ScalarValue::from("1700000000");
    assert_eq!(
        through_variant(digits(), DataType::TimestampMicros),
        scalar_cast(&digits(), &DataType::TimestampMicros),
    );
    assert!(through_variant(digits(), DataType::TimestampMicros).is_err());
    assert_same(
        &through_variant(19_000i64.into(), DataType::Date32).unwrap(),
        &ScalarValue::Date32(19_000),
        "days",
    );
    assert_eq!(
        through_variant(i64::MAX.into(), DataType::Date32),
        Err(ErrorCode::Overflow)
    );
}

#[test]
fn try_cast_reports_an_invalid_decimal_type_for_every_encoding() {
    let target = DataType::Decimal(39, 0);
    for vector in encodings(&ScalarValue::Int64(1)) {
        let error = cast_vector_with_active(&vector, None, &target, true).unwrap_err();
        assert_eq!(error.code, target_error(&target));
    }
}

#[test]
fn mixed_active_masks_evaluate_selected_rows_and_ignore_inactive_failures() {
    let cases: Vec<(DataType, DataType, Vec<ScalarValue>)> = vec![
        (
            DataType::Binary,
            DataType::Utf8,
            vec![
                ScalarValue::Binary(b"ok".to_vec()),
                ScalarValue::Binary(vec![0xff, 0xfe]),
                ScalarValue::Binary("Z\u{fc}rich".as_bytes().to_vec()),
                ScalarValue::Null(DataType::Binary),
            ],
        ),
        (
            DataType::Utf8,
            DataType::Int32,
            vec![
                ScalarValue::Utf8("42".into()),
                ScalarValue::Utf8("not-an-int".into()),
                ScalarValue::Utf8("-7".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        ),
        (
            DataType::Int64,
            DataType::Date32,
            vec![
                ScalarValue::Int64(19_000),
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Int64(-1),
                ScalarValue::Null(DataType::Int64),
            ],
        ),
        (
            DataType::Variant,
            DataType::TimestampMicros,
            vec![
                ScalarValue::Variant(
                    goose_ir::variant::parse_json(r#""2026-11-27T00:00:00Z""#).unwrap(),
                ),
                ScalarValue::Variant(goose_ir::variant::parse_json(r#""1700000000""#).unwrap()),
                ScalarValue::Variant(goose_ir::variant::parse_json("12345").unwrap()),
                ScalarValue::Null(DataType::Variant),
            ],
        ),
    ];

    let mask = Bitmap::from_bools(&[true, false, true, true]);
    for (source, target, rows) in cases {
        let flat = Vector::from_scalars(&source, &rows).unwrap();
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 2, 3]),
            values: Arc::new(flat.to_flat()),
            nulls: None,
        });
        for vector in [flat, dict] {
            let out = cast_vector_with_active(&vector, Some(&mask), &target, false).unwrap();
            for lane in [0usize, 2, 3] {
                let expected = rows[lane].cast_to(&target).unwrap();
                assert_same(
                    &out.get_scalar(lane),
                    &expected,
                    &format!("mixed mask lane {lane}: {source} -> {target}"),
                );
            }
            assert!(out.get_scalar(1).is_null());
        }
    }
}

fn target_error(target: &DataType) -> ErrorCode {
    ScalarValue::Int64(1).cast_to(target).unwrap_err().code()
}
