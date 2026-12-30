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

use goose_common::ErrorCode;
use goose_common::IrError;
use goose_types::DataType;
use goose_types::decimal::checked_coefficient;
use goose_types::decimal::compare;
use goose_types::decimal::decimal_type;
use goose_types::decimal::format;
use goose_types::decimal::from_be_bytes;
use goose_types::decimal::from_f64;
use goose_types::decimal::integer_ratio;
use goose_types::decimal::minimal_be_bytes;
use goose_types::decimal::normalize;
use goose_types::decimal::parse_coefficient;
use goose_types::decimal::rescale;

#[test]
fn integer_ratios_round_once_across_the_exact_conversion_boundary() {
    let limit = 1u64 << 53;
    for (value, count, expected) in [
        (limit as i128 - 1, limit, 1.0f64.next_down()),
        (limit as i128, 3, limit as f64 / 3.0),
        (limit as i128 + 1, 3, 3_002_399_751_580_331.0),
        (limit as i128, limit + 1, 1.0f64.next_down()),
        (0, u64::MAX, 0.0),
        (i128::MAX, u64::MAX, (1u128 << 63) as f64),
    ] {
        assert_eq!(integer_ratio(value, count).to_bits(), expected.to_bits());
        if value != 0 {
            assert_eq!(
                integer_ratio(-value, count).to_bits(),
                (-expected).to_bits()
            );
        }
    }
    assert_eq!(integer_ratio(i128::MIN, 1), i128::MIN as f64);
}

#[test]
fn binary_coefficients_round_once_before_checking_precision() {
    for (value, scale, expected) in [
        (2f64.powi(63), 0, 1i128 << 63),
        (0.1, 38, 10_000_000_000_000_000_555_111_512_312_578_270_212),
        (2.675, 2, 267),
        (0.125, 2, 13),
        (f64::from_bits(1), 38, 0),
        (150.0, -2, 2),
        (150.0f64.next_down(), -2, 1),
        (1e128, i8::MIN, 1),
    ] {
        assert_eq!(from_f64(value, 38, scale), Ok(expected));
        assert_eq!(from_f64(-value, 38, scale), Ok(-expected));
    }
    for value in [9.5, f64::MAX] {
        assert!(matches!(from_f64(value, 1, 0), Err(IrError::Overflow(_))));
    }
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            from_f64(value, 1, 0),
            Err(IrError::InvalidDecimal(_))
        ));
    }
}

#[test]
fn raw_coefficients_support_the_full_signed_scale_range() {
    assert_eq!(rescale(5, -2, 0), Ok(500));
    assert_eq!(rescale(-150, 0, -2), Ok(-2));
    assert_eq!(rescale(0, i8::MIN, i8::MAX), Ok(0));
    assert!(matches!(
        rescale(1, i8::MIN, i8::MAX),
        Err(IrError::Overflow(_))
    ));
    for tiny in [i128::MIN, 0, i128::MAX] {
        assert_eq!(rescale(tiny, i8::MAX, i8::MIN), Ok(0));
        for large in [-1i128, 0, 1] {
            let order = 0.cmp(&large).then(tiny.cmp(&0));
            assert_eq!(compare(tiny, 39, large, 0), order);
            assert_eq!(compare(large, i8::MIN, tiny, i8::MAX), order.reverse());
        }
    }
    assert_eq!(format(-5, i8::MIN), format!("-5{}", "0".repeat(128)));
    assert_eq!(format(0, -2), "0");
    assert_eq!(format(5, i8::MAX), format!("0.{}5", "0".repeat(126)));
}

#[test]
fn exponents_beyond_32_bits_saturate_to_zero_or_overflow() {
    for zero in ["0e99999999999", "1e-99999999999999999999", "-5E-2147483649"] {
        assert_eq!(parse_coefficient(zero, 10, 4).unwrap(), 0, "{zero}");
    }
    for overflow in ["1e99999999999", "1e+99999999999999999999"] {
        assert!(
            matches!(
                parse_coefficient(overflow, 38, 0),
                Err(IrError::Overflow(_))
            ),
            "{overflow}"
        );
    }
    for invalid in ["1e", "1e+", "1e+-5", "1e5.5", "1e 5", "1e٣"] {
        assert!(
            matches!(
                parse_coefficient(invalid, 10, 4),
                Err(IrError::InvalidDecimal(_))
            ),
            "{invalid}"
        );
    }
    assert_eq!(parse_coefficient("-1.5e-3", 10, 4).unwrap(), -15);
}

fn max_coefficient(precision: u32) -> i128 {
    10i128.pow(precision) - 1
}

#[test]
fn decimal_type_accepts_only_supported_precision_and_scale() {
    for (p, s) in [(1, 0), (1, 1), (10, 10), (38, 0), (38, 38)] {
        assert_eq!(
            decimal_type(p, s),
            Ok(DataType::Decimal(p as u8, s as i8)),
            "DECIMAL({p},{s})"
        );
    }
    for (p, s) in [
        (0, 0),
        (-1, 0),
        (39, 0),
        (i32::MAX, 0),
        (1, 2),
        (38, 39),
        (5, -1),
        (5, i32::MIN),
    ] {
        let err = decimal_type(p, s).unwrap_err();
        assert!(
            matches!(err, IrError::InvalidDecimal(_)),
            "DECIMAL({p},{s})"
        );
        assert_eq!(err.code(), ErrorCode::InvalidSql);
    }
}

#[test]
fn rescale_rounds_half_away_from_zero_and_detects_upscale_overflow() {
    let half = 5 * 10i128.pow(37);
    let cases: [(i128, i8, i8, i128); 21] = [
        (15, 1, 0, 2),
        (-15, 1, 0, -2),
        (14, 1, 0, 1),
        (-14, 1, 0, -1),
        (5, 1, 0, 1),
        (-5, 1, 0, -1),
        (4, 1, 0, 0),
        (-4, 1, 0, 0),
        (12_345, 3, 1, 123),
        (12_350, 3, 1, 124),
        (-12_350, 3, 1, -124),
        (0, 38, 0, 0),
        (max_coefficient(38), 38, 0, 1),
        (half, 38, 0, 1),
        (half - 1, 38, 0, 0),
        (i128::MAX, 38, 0, 2),
        (i128::MIN, 38, 0, -2),
        (7, 0, 0, 7),
        (1, 0, 38, 10i128.pow(38)),
        (-1, 0, 38, -(10i128.pow(38))),
        (-17, 2, 5, -17_000),
    ];
    for (value, from, to, expected) in cases {
        assert_eq!(
            rescale(value, from, to).unwrap(),
            expected,
            "rescale({value}, {from}, {to})"
        );
    }
    for (value, from, to) in [
        (2, 0, 38),
        (-2, 0, 38),
        (i128::MAX, 0, 1),
        (i128::MIN, 0, 1),
        (i128::MIN / 10 - 1, 0, 1),
    ] {
        assert!(
            matches!(rescale(value, from, to), Err(IrError::Overflow(_))),
            "rescale({value}, {from}, {to})"
        );
    }
}

#[test]
fn compare_normalize_and_format_handle_sign_scale_and_extremes() {
    let max = max_coefficient(38);
    let cases: [(i128, i8, i128, i8, Ordering); 11] = [
        (15, 1, 2, 0, Ordering::Less),
        (-15, 1, -1, 0, Ordering::Less),
        (-10, 1, -1, 0, Ordering::Equal),
        (1, 0, 10, 1, Ordering::Equal),
        (-5, 1, 0, 0, Ordering::Less),
        (5, 1, 0, 0, Ordering::Greater),
        (max, 38, 1, 0, Ordering::Less),
        (1, 38, 0, 0, Ordering::Greater),
        (-1, 38, 0, 0, Ordering::Less),
        (i128::MAX, 0, i128::MAX, 38, Ordering::Greater),
        (i128::MIN, 0, i128::MIN, 0, Ordering::Equal),
    ];
    for (a, sa, b, sb, expected) in cases {
        assert_eq!(compare(a, sa, b, sb), expected, "{a}e-{sa} vs {b}e-{sb}");
        assert_eq!(compare(b, sb, a, sa), expected.reverse());
    }
    assert_eq!(normalize(0, 5), (0, 0));
    assert_eq!(normalize(-1_200, 3), (-12, 1));
    assert_eq!(normalize(1_200, 0), (1_200, 0));
    assert_eq!(normalize(10i128.pow(38), 38), (1, 0));
    let texts: [(i128, i8, &str); 9] = [
        (0, 0, "0"),
        (0, 3, "0.000"),
        (-5, 3, "-0.005"),
        (5, 1, "0.5"),
        (-10, 1, "-1.0"),
        (max, 38, "0.99999999999999999999999999999999999999"),
        (-max, 0, "-99999999999999999999999999999999999999"),
        (i128::MIN, 0, "-170141183460469231731687303715884105728"),
        (i128::MIN, 38, "-1.70141183460469231731687303715884105728"),
    ];
    for (value, scale, text) in texts {
        assert_eq!(format(value, scale), text);
    }
}

#[test]
fn coefficient_bounds_and_big_endian_encodings_round_trip() {
    for p in [1u8, 2, 18, 19, 37, 38] {
        let max = max_coefficient(p.into());
        assert_eq!(checked_coefficient(max, p, 0).unwrap(), max);
        assert_eq!(checked_coefficient(-max, p, p as i8).unwrap(), -max);
        for outside in [max + 1, -max - 1] {
            assert!(matches!(
                checked_coefficient(outside, p, 0),
                Err(IrError::Overflow(_))
            ));
        }
    }
    assert!(matches!(
        checked_coefficient(i128::MIN, 38, 0),
        Err(IrError::Overflow(_))
    ));
    assert!(matches!(
        checked_coefficient(0, 3, 4),
        Err(IrError::InvalidDecimal(_))
    ));

    let minimal: [(i128, &[u8]); 9] = [
        (0, &[0x00]),
        (1, &[0x01]),
        (127, &[0x7f]),
        (128, &[0x00, 0x80]),
        (255, &[0x00, 0xff]),
        (256, &[0x01, 0x00]),
        (-1, &[0xff]),
        (-128, &[0x80]),
        (-129, &[0xff, 0x7f]),
    ];
    for (value, bytes) in minimal {
        assert_eq!(minimal_be_bytes(value), bytes, "{value}");
        assert_eq!(from_be_bytes(bytes).unwrap(), value);
    }
    let max = max_coefficient(38);
    for value in [i128::MAX, i128::MIN, max, -max] {
        let bytes = minimal_be_bytes(value);
        assert_eq!(bytes.len(), 16, "{value}");
        assert_eq!(from_be_bytes(&bytes).unwrap(), value);
    }
    // Redundant sign-extension bytes beyond 16 are accepted.
    let mut negative = vec![0xff; 4];
    negative.extend_from_slice(&(-2i128).to_be_bytes());
    assert_eq!(from_be_bytes(&negative).unwrap(), -2);
    let mut positive = vec![0x00; 3];
    positive.extend_from_slice(&i128::MAX.to_be_bytes());
    assert_eq!(from_be_bytes(&positive).unwrap(), i128::MAX);
    // A 17th significant byte cannot be represented.
    let mut wide = vec![0x00];
    wide.extend_from_slice(&[0x80; 16]);
    let mut wide_one = vec![0x01];
    wide_one.extend_from_slice(&[0x00; 16]);
    for bytes in [wide, wide_one] {
        assert!(matches!(from_be_bytes(&bytes), Err(IrError::Overflow(_))));
    }
    assert!(matches!(
        from_be_bytes(&[]),
        Err(IrError::InvalidDecimal(_))
    ));
}
