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

//! Unit tests for Batch 1 scalar functions: timezone/calendar, hash/base64/UUID,
//! safe division/zero helpers, and math/trig/width_bucket kernels.

use std::collections::HashSet;

use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::days_from_civil;
use goose_vector::Bitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn reg() -> &'static FuncRegistry {
    FuncRegistry::get()
}

fn eval1(func: ScalarFunc, args: &[ScalarValue], out: &DataType) -> ScalarValue {
    reg()
        .eval_scalar_func(func, args, out)
        .unwrap_or_else(|e| panic!("{func} failed: {e}"))
}

fn ts_utc(y: i32, m: u32, d: u32, h: i64, min: i64, s: i64) -> ScalarValue {
    let days = i64::from(days_from_civil(y, m, d));
    ScalarValue::TimestampMicros(
        days * 86_400_000_000 + h * 3_600_000_000 + min * 60_000_000 + s * 1_000_000,
    )
}

#[test]
fn convert_timezone_handles_iana_dst_and_fixed_offsets() {
    let winter_utc = ts_utc(2024, 1, 15, 15, 0, 0);
    let winter_ny = eval1(
        ScalarFunc::ConvertTimezone,
        &[
            ScalarValue::Utf8("America/New_York".into()),
            winter_utc.clone(),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(winter_ny, ts_utc(2024, 1, 15, 10, 0, 0));

    let summer_utc = ts_utc(2024, 7, 15, 15, 0, 0);
    let summer_ny = eval1(
        ScalarFunc::ConvertTimezone,
        &[ScalarValue::Utf8("America/New_York".into()), summer_utc],
        &DataType::TimestampMicros,
    );
    assert_eq!(summer_ny, ts_utc(2024, 7, 15, 11, 0, 0));

    let ny_to_shanghai = eval1(
        ScalarFunc::ConvertTimezone,
        &[
            ScalarValue::Utf8("America/New_York".into()),
            ScalarValue::Utf8("Asia/Shanghai".into()),
            ts_utc(2024, 1, 15, 10, 0, 0),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(ny_to_shanghai, ts_utc(2024, 1, 15, 23, 0, 0));

    let fixed_offset = eval1(
        ScalarFunc::ConvertTimezone,
        &[
            ScalarValue::Utf8("+05:30".into()),
            ts_utc(2024, 1, 15, 0, 0, 0),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(fixed_offset, ts_utc(2024, 1, 15, 5, 30, 0));

    let err = reg()
        .eval_scalar_func(
            ScalarFunc::ConvertTimezone,
            &[ScalarValue::Utf8("Invalid/Zone".into()), winter_utc],
            &DataType::TimestampMicros,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
}

#[test]
fn date_trunc_with_timezone_respects_local_boundaries_and_dst() {
    // 2024-01-01 18:00:00Z is 2024-01-02 02:00:00 in Asia/Shanghai -> trunc day = 2024-01-01
    // 16:00:00Z
    let out = eval1(
        ScalarFunc::DateTrunc,
        &[
            ScalarValue::Utf8("day".into()),
            ts_utc(2024, 1, 1, 18, 0, 0),
            ScalarValue::Utf8("Asia/Shanghai".into()),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(out, ts_utc(2024, 1, 1, 16, 0, 0));

    // Fall-back day in America/New_York (2024-11-03):
    // 05:30Z = 01:30 EDT (-04:00) -> trunc hour = 05:00Z
    // 06:30Z = 01:30 EST (-05:00) -> trunc hour = 06:00Z
    let edt_hour = eval1(
        ScalarFunc::DateTrunc,
        &[
            ScalarValue::Utf8("hour".into()),
            ts_utc(2024, 11, 3, 5, 30, 0),
            ScalarValue::Utf8("America/New_York".into()),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(edt_hour, ts_utc(2024, 11, 3, 5, 0, 0));

    let est_hour = eval1(
        ScalarFunc::DateTrunc,
        &[
            ScalarValue::Utf8("hour".into()),
            ts_utc(2024, 11, 3, 6, 30, 0),
            ScalarValue::Utf8("America/New_York".into()),
        ],
        &DataType::TimestampMicros,
    );
    assert_eq!(est_hour, ts_utc(2024, 11, 3, 6, 0, 0));
}

#[test]
fn calendar_constructors_epoch_ms_and_last_day() {
    assert_eq!(
        eval1(
            ScalarFunc::MakeDate,
            &[
                ScalarValue::Int64(2024),
                ScalarValue::Int64(2),
                ScalarValue::Int64(29)
            ],
            &DataType::Date32,
        ),
        ScalarValue::Date32(days_from_civil(2024, 2, 29))
    );
    assert_eq!(
        eval1(
            ScalarFunc::MakeTimestamp,
            &[
                ScalarValue::Int64(2024),
                ScalarValue::Int64(2),
                ScalarValue::Int64(29),
                ScalarValue::Int64(12),
                ScalarValue::Int64(34),
                ScalarValue::Float64(56.5),
            ],
            &DataType::TimestampMicros,
        ),
        ScalarValue::TimestampMicros(
            i64::from(days_from_civil(2024, 2, 29)) * 86_400_000_000
                + 12 * 3_600_000_000
                + 34 * 60_000_000
                + 56_500_000
        )
    );
    assert_eq!(
        eval1(
            ScalarFunc::EpochMs,
            &[ScalarValue::TimestampMicros(-1_500)],
            &DataType::Int64,
        ),
        ScalarValue::Int64(-2)
    );
    assert_eq!(
        eval1(
            ScalarFunc::LastDay,
            &[ScalarValue::Date32(days_from_civil(2024, 2, 1))],
            &DataType::Date32,
        ),
        ScalarValue::Date32(days_from_civil(2024, 2, 29))
    );
    assert_eq!(
        eval1(
            ScalarFunc::LastDay,
            &[
                ScalarValue::Date32(days_from_civil(2024, 1, 3)),
                ScalarValue::Utf8("week".into())
            ],
            &DataType::Date32,
        ),
        ScalarValue::Date32(days_from_civil(2024, 1, 7))
    );
}

#[test]
fn crypto_hash_and_base64_vectors_and_selectivity() {
    // RFC 1321 MD5 & FIPS 180-4 SHA-256 reference vectors
    assert_eq!(
        eval1(
            ScalarFunc::Md5,
            &[ScalarValue::Utf8("".into())],
            &DataType::Utf8
        ),
        ScalarValue::Utf8("d41d8cd98f00b204e9800998ecf8427e".into())
    );
    assert_eq!(
        eval1(
            ScalarFunc::Md5,
            &[ScalarValue::Utf8(
                "The quick brown fox jumps over the lazy dog".into()
            )],
            &DataType::Utf8
        ),
        ScalarValue::Utf8("9e107d9d372bb6826bd81d3542a419d6".into())
    );
    assert_eq!(
        eval1(
            ScalarFunc::Sha256,
            &[ScalarValue::Utf8(
                "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq".into()
            )],
            &DataType::Utf8
        ),
        ScalarValue::Utf8(
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1".into()
        )
    );

    // Base64 decode must skip invalid inactive rows under a selectivity mask.
    let col = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("aGVsbG8=".into()),
            ScalarValue::Utf8("!!!bad!!!".into()),
            ScalarValue::Utf8("d29ybGQ=".into()),
        ],
    )
    .unwrap();
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let out = reg()
        .eval_scalar(
            ScalarFunc::Base64Decode,
            &[&col],
            Some(&active),
            &DataType::Binary,
            3,
        )
        .unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Binary(b"hello".to_vec()));
    assert!(out.get_scalar(1).is_null());
    assert_eq!(out.get_scalar(2), ScalarValue::Binary(b"world".to_vec()));

    let try_out = reg()
        .eval_scalar(
            ScalarFunc::TryBase64Decode,
            &[&col],
            None,
            &DataType::Binary,
            3,
        )
        .unwrap();
    assert_eq!(
        try_out.get_scalar(0),
        ScalarValue::Binary(b"hello".to_vec())
    );
    assert!(try_out.get_scalar(1).is_null());
    assert_eq!(
        try_out.get_scalar(2),
        ScalarValue::Binary(b"world".to_vec())
    );
}

#[test]
fn non_deterministic_uuid_and_random_never_constant_fold_and_stay_distinct() {
    for func in [ScalarFunc::Uuid, ScalarFunc::UuidV7, ScalarFunc::Random] {
        let expr = goose_ir::scalar_fn(func, vec![]);
        assert!(
            reg().eval_constant_expr(&expr).is_none(),
            "{func} must not constant fold"
        );
    }

    let v4 = reg()
        .eval_scalar(ScalarFunc::Uuid, &[], None, &DataType::Utf8, 32)
        .unwrap();
    let mut seen_v4 = HashSet::new();
    for i in 0..32 {
        let ScalarValue::Utf8(s) = v4.get_scalar(i) else {
            panic!("expected utf8 uuid");
        };
        assert_eq!(s.len(), 36);
        assert_eq!(&s[14..15], "4");
        assert!(matches!(&s[19..20], "8" | "9" | "a" | "b"));
        assert!(seen_v4.insert(s));
    }

    let v7 = reg()
        .eval_scalar(ScalarFunc::UuidV7, &[], None, &DataType::Utf8, 32)
        .unwrap();
    let mut prev = String::new();
    for i in 0..32 {
        let ScalarValue::Utf8(s) = v7.get_scalar(i) else {
            panic!("expected utf8 uuid_v7");
        };
        assert_eq!(s.len(), 36);
        assert_eq!(&s[14..15], "7");
        assert!(matches!(&s[19..20], "8" | "9" | "a" | "b"));
        if !prev.is_empty() {
            assert!(
                s > prev,
                "UUID_V7 should be strictly increasing within a batch"
            );
        }
        prev = s;
    }

    let rnd = reg()
        .eval_scalar(ScalarFunc::Random, &[], None, &DataType::Float64, 32)
        .unwrap();
    let mut bits = HashSet::new();
    for i in 0..32 {
        let ScalarValue::Float64(x) = rnd.get_scalar(i) else {
            panic!("expected float64 random");
        };
        assert!((0.0..1.0).contains(&x));
        bits.insert(x.to_bits());
    }
    assert!(bits.len() > 1);

    let run_sim = |seed: u64, micros: i64| {
        let sim = goose_ir::runtime::SimRuntime::from_seed(seed);
        let host = goose_ir::GlobalContext::isolated()
            .unix_micros(micros)
            .simulation(sim)
            .build();
        let u4 = reg()
            .eval_scalar_for_host(&host, ScalarFunc::Uuid, &[], None, &DataType::Utf8, 4)
            .unwrap();
        let u7 = reg()
            .eval_scalar_for_host(&host, ScalarFunc::UuidV7, &[], None, &DataType::Utf8, 4)
            .unwrap();
        let rf = reg()
            .eval_scalar_for_host(&host, ScalarFunc::Random, &[], None, &DataType::Float64, 4)
            .unwrap();
        (u4, u7, rf)
    };
    let (u4_a, u7_a, rf_a) = run_sim(42, 1_700_000_000_000_000);
    let (u4_b, u7_b, rf_b) = run_sim(42, 1_700_000_000_000_000);
    let (u4_c, u7_c, rf_c) = run_sim(99, 1_800_000_000_000_000);
    for i in 0..4 {
        assert_eq!(u4_a.get_scalar(i), u4_b.get_scalar(i));
        assert_eq!(u7_a.get_scalar(i), u7_b.get_scalar(i));
        assert_eq!(rf_a.get_scalar(i), rf_b.get_scalar(i));
        assert_ne!(u4_a.get_scalar(i), u4_c.get_scalar(i));
        assert_ne!(u7_a.get_scalar(i), u7_c.get_scalar(i));
        assert_ne!(rf_a.get_scalar(i), rf_c.get_scalar(i));
    }
}

#[test]
fn div0_zeroifnull_nullifzero_and_width_bucket_edge_cases() {
    assert_eq!(
        eval1(
            ScalarFunc::Div0,
            &[ScalarValue::Float64(10.0), ScalarValue::Float64(0.0)],
            &DataType::Float64
        ),
        ScalarValue::Float64(0.0)
    );
    assert_eq!(
        eval1(
            ScalarFunc::Div0,
            &[
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Float64(0.0)
            ],
            &DataType::Float64
        ),
        ScalarValue::Null(DataType::Float64)
    );

    assert_eq!(
        eval1(
            ScalarFunc::ZeroIfNull,
            &[ScalarValue::Null(DataType::Int32)],
            &DataType::Int32
        ),
        ScalarValue::Int32(0)
    );
    assert_eq!(
        eval1(
            ScalarFunc::NullIfZero,
            &[ScalarValue::Float64(-0.0)],
            &DataType::Float64
        ),
        ScalarValue::Null(DataType::Float64)
    );
    assert_eq!(
        eval1(ScalarFunc::Pi, &[], &DataType::Float64),
        ScalarValue::Float64(std::f64::consts::PI)
    );

    // Extreme finite bounds (span overflows f64) still compute valid buckets without NaN.
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(f64::MIN),
                ScalarValue::Float64(f64::MAX),
                ScalarValue::Int64(10),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(6)
    );
    // Constant PI() still folds cleanly.
    let pi_expr: Expr = goose_ir::scalar_fn(ScalarFunc::Pi, vec![]);
    assert_eq!(
        reg().eval_constant_expr(&pi_expr),
        Some(ScalarValue::Float64(std::f64::consts::PI))
    );
}

#[test]
fn xxhash64_normalizes_equal_decimals_and_constant_fast_paths_respect_active_mask() {
    // Equal decimals with different precision/scale must hash identically.
    let d1 = eval1(
        ScalarFunc::Xxhash64,
        &[ScalarValue::Decimal128(10, 10, 1)],
        &DataType::Int64,
    );
    let d2 = eval1(
        ScalarFunc::Xxhash64,
        &[ScalarValue::Decimal128(100, 18, 2)],
        &DataType::Int64,
    );
    assert_eq!(d1, d2);

    let z1 = eval1(
        ScalarFunc::Xxhash64,
        &[ScalarValue::Decimal128(0, 5, 1)],
        &DataType::Int64,
    );
    let z2 = eval1(
        ScalarFunc::Xxhash64,
        &[ScalarValue::Decimal128(0, 18, 4)],
        &DataType::Int64,
    );
    assert_eq!(z1, z2);

    // Constant inputs must still null inactive rows.
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true]));
    let assert_masked = |vec: Vector| {
        assert!(!vec.get_scalar(0).is_null());
        assert!(vec.get_scalar(1).is_null());
        assert!(!vec.get_scalar(2).is_null());
    };

    let c_utf8 = Vector::new_constant(ScalarValue::Utf8("aGVsbG8=".into()), 3);
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::Xxhash64,
                &[&c_utf8],
                Some(&active),
                &DataType::Int64,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::Md5,
                &[&c_utf8],
                Some(&active),
                &DataType::Utf8,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::Sha256,
                &[&c_utf8],
                Some(&active),
                &DataType::Utf8,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::Base64Encode,
                &[&c_utf8],
                Some(&active),
                &DataType::Utf8,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::Base64Decode,
                &[&c_utf8],
                Some(&active),
                &DataType::Binary,
                3,
            )
            .unwrap(),
    );

    let c_null = Vector::new_null(DataType::Null, 3);
    let c_i32 = Vector::new_constant(ScalarValue::Int32(7), 3);
    let c_f64 = Vector::new_constant(ScalarValue::Float64(5.0), 3);
    let c_b1 = Vector::new_constant(ScalarValue::Float64(0.0), 3);
    let c_b2 = Vector::new_constant(ScalarValue::Float64(10.0), 3);
    let c_cnt = Vector::new_constant(ScalarValue::Int64(5), 3);
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::ZeroIfNull,
                &[&c_null],
                Some(&active),
                &DataType::Int64,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::ZeroIfNull,
                &[&c_i32],
                Some(&active),
                &DataType::Int32,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::IsNan,
                &[&c_i32],
                Some(&active),
                &DataType::Boolean,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(
                ScalarFunc::WidthBucket,
                &[&c_f64, &c_b1, &c_b2, &c_cnt],
                Some(&active),
                &DataType::Int64,
                3,
            )
            .unwrap(),
    );
    assert_masked(
        reg()
            .eval_scalar(ScalarFunc::Pi, &[], Some(&active), &DataType::Float64, 3)
            .unwrap(),
    );
}

#[test]
fn round_large_float_and_width_bucket_exact_boundary_regressions() {
    // Large exact integer floats must not lose low significand bits when scaled by 10^digits.
    for (val, digits, expected) in [
        (f64::MAX, -6, f64::MAX),
        (1e-310, 309, 0.0),
        (1.6e-310, 310, 2e-310),
        (f64::from_bits(1), 323, 0.0),
        (9_007_199_254_740_991.0f64, 1i64, 9_007_199_254_740_991.0f64),
        (-9_007_199_254_740_991.0, 2, -9_007_199_254_740_991.0),
        (4_503_599_627_370_496.0, 3, 4_503_599_627_370_496.0),
        (1_234_567_890_123_456.5, 1, 1_234_567_890_123_456.5),
        (500_000_000_000_000.25, 1, 500_000_000_000_000.0 + 0.3125),
    ] {
        assert_eq!(
            eval1(
                ScalarFunc::Round,
                &[ScalarValue::Float64(val), ScalarValue::Int64(digits)],
                &DataType::Float64
            ),
            ScalarValue::Float64(expected),
            "ROUND({val}, {digits}) mismatch"
        );
    }
    let neg_zero = eval1(
        ScalarFunc::Round,
        &[ScalarValue::Float64(-0.0), ScalarValue::Int64(2)],
        &DataType::Float64,
    );
    assert!(matches!(neg_zero, ScalarValue::Float64(f) if f == 0.0 && f.is_sign_negative()));

    for (x, bound, expected) in [
        (-1e-300, 1e200, 1),
        (-f64::from_bits(1), f64::MAX, 1),
        (0.0, f64::MAX, 2),
    ] {
        for sign in [1.0, -1.0] {
            let args = [
                ScalarValue::Float64(sign * x),
                ScalarValue::Float64(-sign * bound),
                ScalarValue::Float64(sign * bound),
                ScalarValue::Int64(2),
            ];
            assert_eq!(
                eval1(ScalarFunc::WidthBucket, &args, &DataType::Int64),
                ScalarValue::Int64(expected)
            );
        }
    }

    // Exact WIDTH_BUCKET boundaries (ascending & descending) must never fall off by one due
    // to intermediate division rounding (`(29.0 / 100.0) * 100.0 == 28.999999999999996`).
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(29.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(100.0),
                ScalarValue::Int64(100),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(30)
    );
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(71.0),
                ScalarValue::Float64(100.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Int64(100),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(30)
    );
    for k in 0..100i64 {
        assert_eq!(
            eval1(
                ScalarFunc::WidthBucket,
                &[
                    ScalarValue::Float64(k as f64),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Float64(100.0),
                    ScalarValue::Int64(100),
                ],
                &DataType::Int64
            ),
            ScalarValue::Int64(k + 1),
            "ascending boundary k={k}"
        );
        assert_eq!(
            eval1(
                ScalarFunc::WidthBucket,
                &[
                    ScalarValue::Float64((100 - k) as f64),
                    ScalarValue::Float64(100.0),
                    ScalarValue::Float64(0.0),
                    ScalarValue::Int64(100),
                ],
                &DataType::Int64
            ),
            ScalarValue::Int64(k + 1),
            "descending boundary k={k}"
        );
    }
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(100.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(100.0),
                ScalarValue::Int64(100),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(101)
    );
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(100.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Int64(100),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(101)
    );
    // Tiny exponent range and near-i64::MAX count must stay finite and accurate.
    let tiny = 2.0f64.powi(-990);
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(29.0 * tiny),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(100.0 * tiny),
                ScalarValue::Int64(100),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64(30)
    );
    assert_eq!(
        eval1(
            ScalarFunc::WidthBucket,
            &[
                ScalarValue::Float64(0.5),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(1.0),
                ScalarValue::Int64(i64::MAX - 1),
            ],
            &DataType::Int64
        ),
        ScalarValue::Int64((i64::MAX - 1) / 2 + 1)
    );
}

fn translate_reference(s: &str, from: &str, to: &str) -> String {
    let from_chars: Vec<char> = from.chars().collect();
    let to_chars: Vec<char> = to.chars().collect();
    let mut out = String::new();
    for ch in s.chars() {
        match from_chars.iter().position(|&fc| fc == ch) {
            Some(idx) => {
                if let Some(&rep) = to_chars.get(idx) {
                    out.push(rep);
                }
            }
            None => out.push(ch),
        }
    }
    out
}

#[test]
fn translate_semantics_ascii_fast_path_utf8_and_nulls() {
    assert!(goose_function::scalar_is_total(ScalarFunc::Translate));
    assert!(goose_function::expr_is_infallible(
        &goose_ir::scalar_fn(
            ScalarFunc::Translate,
            vec![goose_ir::lit("abc"), goose_ir::lit("a"), goose_ir::lit("A"),],
        ),
        None,
    ));

    let cases = [
        ("abcd1'23aa4", "a4'", "B5_", "Bbcd1_23BB5"),
        ("abcd1234", "a4", "", "bcd123"),
        ("abcd1234", "a4", "A", "Abcd123"),
        // First-occurrence wins in `from`, keeping character index alignment with `to`.
        ("aaa", "aa", "XY", "XXX"),
        ("ab", "aab", "XYZ", "XZ"),
        ("abc", "aa", "", "bc"),
        ("a", "aa", "aX", "a"),
        ("é", "éé", "éX", "é"),
        // Simultaneous single-pass swap and extra `to` characters ignored.
        ("xy", "xy", "yx", "yx"),
        ("abc", "a", "XYZ", "Xbc"),
        // Empty string boundaries and identity mappings.
        ("", "abc", "xyz", ""),
        ("hello", "", "xyz", "hello"),
        ("hello", "", "", "hello"),
        ("hello", "elo", "elo", "hello"),
        ("unchanged", "xyz", "123", "unchanged"),
        // ASCII fast path with multi-byte UTF-8 input and NUL bytes.
        ("héllo", "hl", "HL", "HéLLo"),
        ("héllo世界!", "h!", "H", "Héllo世界"),
        ("a\0b\0c", "\0b", "X", "aXXc"),
        ("a\0b", "b", "\0", "a\0\0"),
        // General UTF-8 (`SmallUtf8`) mapping, deletion, and byte-width expansion.
        ("héllo世界", "é世", "e地", "hello地界"),
        ("αβγδ", "βδ", "B", "αBγ"),
        ("🦀a🦆b🦀", "🦀🦆", "🦢", "🦢ab🦢"),
        ("aaaa", "a", "🦀", "🦀🦀🦀🦀"),
        ("🦀🦀", "🦀", "", ""),
        // Large UTF-8 (`> 16` distinct keys) with duplicate before and after promotion.
        (
            "αβγδεζηθικλμνξοπρςστυφχψω",
            "αβγδεζηθικλμνξοπρςα",
            "ABCDEFGHIJKLMNOPQR!",
            "ABCDEFGHIJKLMNOPQRστυφχψω",
        ),
        (
            "αβγδεζηθικλμνξοπρσ",
            "αβγδεζηθικλμνξοπρσ",
            "αβγδεζηθικλμνξοπ",
            "αβγδεζηθικλμνξοπ",
        ),
    ];
    for (input, from, to, expected) in cases {
        let got = eval1(
            ScalarFunc::Translate,
            &[
                ScalarValue::Utf8(input.into()),
                ScalarValue::Utf8(from.into()),
                ScalarValue::Utf8(to.into()),
            ],
            &DataType::Utf8,
        );
        assert_eq!(
            got,
            ScalarValue::Utf8(expected.into()),
            "translate({input:?}, {from:?}, {to:?})"
        );
        assert_eq!(translate_reference(input, from, to), expected);
    }

    // Constant folding folds literal calls identically.
    let folded = reg().eval_constant_expr(&goose_ir::scalar_fn(
        ScalarFunc::Translate,
        vec![
            goose_ir::lit("héllo世界"),
            goose_ir::lit("é世"),
            goose_ir::lit("e地"),
        ],
    ));
    assert_eq!(folded, Some(ScalarValue::Utf8("hello地界".into())));

    // NULL propagation across every argument position.
    let null_utf8 = ScalarValue::Null(DataType::Utf8);
    let null_untyped = ScalarValue::Null(DataType::Null);
    for args in [
        [
            null_utf8.clone(),
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("b".into()),
        ],
        [
            ScalarValue::Utf8("a".into()),
            null_utf8.clone(),
            ScalarValue::Utf8("b".into()),
        ],
        [
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("a".into()),
            null_utf8.clone(),
        ],
        [
            null_untyped.clone(),
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("b".into()),
        ],
        [
            ScalarValue::Utf8("a".into()),
            null_untyped.clone(),
            ScalarValue::Utf8("b".into()),
        ],
        [
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("a".into()),
            null_untyped,
        ],
    ] {
        assert_eq!(
            eval1(ScalarFunc::Translate, &args, &DataType::Utf8),
            ScalarValue::Null(DataType::Utf8)
        );
    }
}

#[test]
fn translate_vectorized_dictionary_selectivity_and_differential_property() {
    // 1. Dictionary preservation with constant `from`/`to` and sparse active mask.
    let dict_values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("héllo".into()),
            ScalarValue::Utf8("world_long_string_out_of_line".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("no_match_here".into()),
        ],
    )
    .unwrap();
    let indices = goose_vector::AlignedBuffer::from_slice(&[0u32, 1, 2, 3, 0, 1, 3, 0, 1, 2]);
    let dict_vec = Vector::from_dictionary(indices, dict_values, None).unwrap();
    let c_from = Vector::new_constant(ScalarValue::Utf8("hl_".into()), 10);
    let c_to = Vector::new_constant(ScalarValue::Utf8("HL".into()), 10);
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, true, false, true, false, true, true, true, true,
    ]));
    let out = reg()
        .eval_scalar(
            ScalarFunc::Translate,
            &[&dict_vec, &c_from, &c_to],
            Some(&active),
            &DataType::Utf8,
            10,
        )
        .unwrap();
    assert!(
        matches!(out, Vector::Dictionary(_)),
        "expected dictionary output for low-cardinality dictionary input"
    );
    for row in 0..10 {
        let expected = if !active.is_selected(row) {
            ScalarValue::Null(DataType::Utf8)
        } else {
            match dict_vec.get_scalar(row) {
                ScalarValue::Utf8(s) => ScalarValue::Utf8(translate_reference(&s, "hl_", "HL")),
                _ => ScalarValue::Null(DataType::Utf8),
            }
        };
        assert_eq!(out.get_scalar(row), expected, "dict row {row}");
    }

    // 2. Empty batch and empty selectivity mask.
    let empty_str = Vector::new_null(DataType::Utf8, 0);
    let empty_out = reg()
        .eval_scalar(
            ScalarFunc::Translate,
            &[&empty_str, &empty_str, &empty_str],
            None,
            &DataType::Utf8,
            0,
        )
        .unwrap();
    assert_eq!(empty_out.len(), 0);
    let none_active = SelectivityVector::from_bitmap(Bitmap::new_all_unset(10));
    let masked_out = reg()
        .eval_scalar(
            ScalarFunc::Translate,
            &[&dict_vec, &c_from, &c_to],
            Some(&none_active),
            &DataType::Utf8,
            10,
        )
        .unwrap();
    for row in 0..10 {
        assert!(masked_out.get_scalar(row).is_null());
    }

    // 3. Deterministic property test comparing flat constant-map, flat varying-map, and scalar
    //    evaluation against the reference model across ASCII, multi-byte, and >16-key maps.
    let alphabet: &[char] = &[
        'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r',
        '\'', '_', '\0', 'é', 'ü', 'α', 'β', '世', '地', '中', '🦀', '🦆', '🦢',
    ];
    let mut state: u64 = 0x51a7_c0de_1249_cafe;
    let mut next_usize = |bound: usize| -> usize {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((state >> 33) as usize) % bound
    };
    let mut gen_str = |max_len: usize, ascii_only: bool| -> String {
        let len = next_usize(max_len + 1);
        let pool = if ascii_only {
            &alphabet[..21]
        } else {
            alphabet
        };
        let mut s = String::with_capacity(len);
        for _ in 0..len {
            s.push(pool[next_usize(pool.len())]);
        }
        s
    };

    let rows = 128;
    let mut s_vals = Vec::with_capacity(rows);
    let mut f_vals = Vec::with_capacity(rows);
    let mut t_vals = Vec::with_capacity(rows);
    for row in 0..rows {
        let ascii_map = row % 3 == 0;
        let max_map = if row % 5 == 0 { 26 } else { 8 };
        s_vals.push(if row % 11 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(gen_str(28, false))
        });
        f_vals.push(if row % 13 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(gen_str(max_map, ascii_map))
        });
        t_vals.push(if row % 17 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(gen_str(max_map, ascii_map))
        });
    }
    let s_vec = Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap();
    let f_vec = Vector::from_scalars(&DataType::Utf8, &f_vals).unwrap();
    let t_vec = Vector::from_scalars(&DataType::Utf8, &t_vals).unwrap();
    let varying = reg()
        .eval_scalar(
            ScalarFunc::Translate,
            &[&s_vec, &f_vec, &t_vec],
            None,
            &DataType::Utf8,
            rows,
        )
        .unwrap();
    for row in 0..rows {
        let expected = match (&s_vals[row], &f_vals[row], &t_vals[row]) {
            (ScalarValue::Utf8(s), ScalarValue::Utf8(f), ScalarValue::Utf8(t)) => {
                ScalarValue::Utf8(translate_reference(s, f, t))
            }
            _ => ScalarValue::Null(DataType::Utf8),
        };
        assert_eq!(varying.get_scalar(row), expected, "varying row {row}");
    }

    // Constant `from`/`to` over the same flat `s_vec` across ASCII, SmallUtf8, and LargeUtf8 plans.
    for (from, to) in [
        ("ace'_b", "ACE"),
        ("é世🦀a", "e地"),
        ("abcdefghijklmnoéüαβ世🦀", "ABCDEFGHIJKLMNOeuAB地"),
    ] {
        let cf = Vector::new_constant(ScalarValue::Utf8(from.into()), rows);
        let ct = Vector::new_constant(ScalarValue::Utf8(to.into()), rows);
        let batch = reg()
            .eval_scalar(
                ScalarFunc::Translate,
                &[&s_vec, &cf, &ct],
                None,
                &DataType::Utf8,
                rows,
            )
            .unwrap();
        for (row, s_val) in s_vals.iter().enumerate() {
            let expected = match s_val {
                ScalarValue::Utf8(s) => ScalarValue::Utf8(translate_reference(s, from, to)),
                _ => ScalarValue::Null(DataType::Utf8),
            };
            assert_eq!(
                batch.get_scalar(row),
                expected,
                "const ({from:?}, {to:?}) row {row}"
            );
        }
    }
}
