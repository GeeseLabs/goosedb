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

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use goose_common::ErrorCode;
use goose_common::IrError;
use goose_types::DataType;
use goose_types::decimal::parse_coefficient;
use goose_value::ScalarValue;
use goose_value::decimal::parse;

fn max_coefficient(precision: u32) -> i128 {
    10i128.pow(precision) - 1
}

#[test]
fn signed_scale_scalars_preserve_value_and_order() {
    let scaled = ScalarValue::Decimal128(5, 10, -2);
    assert_eq!(scaled.to_string(), "500");
    assert_eq!(scaled, ScalarValue::Decimal128(5000, 10, 1));
    assert_eq!(
        scaled.cast_to(&DataType::Int64),
        Ok(ScalarValue::Int64(500))
    );
    let tiny = ScalarValue::Decimal128(1, 10, i8::MAX);
    let huge = ScalarValue::Decimal128(1, 10, i8::MIN);
    assert!(tiny < scaled && scaled < huge);
    assert_eq!(tiny.cast_to(&DataType::Int64), Ok(ScalarValue::Int64(0)));
    assert!(matches!(
        huge.cast_to(&DataType::Int64),
        Err(IrError::Overflow(_))
    ));
    let hash = |v: ScalarValue| {
        let mut state = DefaultHasher::new();
        v.hash(&mut state);
        state.finish()
    };
    assert_eq!(hash(huge), hash(ScalarValue::Decimal128(10, 10, -127)));
}

#[test]
fn parse_rounds_half_away_from_zero_at_precision_and_scale_bounds() {
    let cases: [(&str, u8, i8, i128); 24] = [
        ("0", 1, 0, 0),
        ("9", 1, 0, 9),
        ("-9", 1, 0, -9),
        ("+7", 1, 0, 7),
        ("0.5", 1, 0, 1),
        ("-0.5", 1, 0, -1),
        ("0.49", 1, 0, 0),
        ("1.5", 1, 0, 2),
        ("0.05", 1, 0, 0),
        (".5", 1, 1, 5),
        ("5.", 1, 0, 5),
        ("-0.95", 2, 1, -10),
        ("  \t12.345\n ", 5, 2, 1_235),
        ("-12.344", 5, 2, -1_234),
        ("1.2349", 5, 2, 123),
        ("-0", 1, 0, 0),
        ("-0.000", 5, 2, 0),
        ("1E2", 3, 0, 100),
        ("1e-1", 1, 1, 1),
        ("25e-2", 2, 1, 3),
        ("1e-2147483648", 38, 38, 0),
        ("00000000000000000000000000000000000000000001", 1, 0, 1),
        ("0.000000000000000000000000000000000000001", 38, 38, 0),
        ("0.000000000000000000000000000000000000005", 38, 38, 1),
    ];
    for (text, p, s, expected) in cases {
        assert_eq!(
            parse_coefficient(text, p, s).unwrap(),
            expected,
            "{text:?} as DECIMAL({p},{s})"
        );
        assert_eq!(
            parse(text, p, s).unwrap(),
            ScalarValue::Decimal128(expected, p, s)
        );
    }
    let nines = "9".repeat(38);
    let max = max_coefficient(38);
    assert_eq!(parse_coefficient(&nines, 38, 0).unwrap(), max);
    assert_eq!(
        parse_coefficient(&format!("-{nines}"), 38, 0).unwrap(),
        -max
    );
    assert_eq!(
        parse_coefficient(&format!("0.{nines}"), 38, 38).unwrap(),
        max
    );
    // A negative zero keeps no sign in the coefficient or the text.
    assert_eq!(parse("-0.00", 3, 2).unwrap().to_string(), "0.00");
}

#[test]
fn parse_rejects_overflow_and_malformed_text_with_distinct_errors() {
    let nines = "9".repeat(39);
    let overflow: [(&str, u8, i8); 11] = [
        ("10", 1, 0),
        ("-10", 1, 0),
        ("9.5", 1, 0),
        ("-9.5", 1, 0),
        ("1", 1, 1),
        ("0.95", 1, 1),
        ("1", 3, 3),
        ("0.9995", 3, 3),
        (&nines, 38, 0),
        ("1e38", 38, 0),
        ("1e2147483647", 38, 0),
    ];
    for (text, p, s) in overflow {
        let err = parse_coefficient(text, p, s).unwrap_err();
        assert!(
            matches!(err, IrError::Overflow(_)),
            "{text:?} as DECIMAL({p},{s}): {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::Overflow);
    }
    let malformed = [
        "", "   ", "+", "-", " - ", ".", "+.", "-.e5", "e5", "1.2.3", "1,5", "1 000", "- 1", "+-1",
        "--1", "abc", "NaN", "inf", "0x10", "12_3", "1e", "1e+", "1e1.5", "1e5e5", "\u{0661}",
    ];
    for text in malformed {
        let err = parse_coefficient(text, 10, 2).unwrap_err();
        assert!(
            matches!(err, IrError::InvalidDecimal(_)),
            "{text:?}: {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::InvalidSql);
    }
    // A well-formed exponent beyond 32 bits saturates, so a huge one overflows.
    assert!(matches!(
        parse_coefficient("1e99999999999", 10, 2),
        Err(IrError::Overflow(_))
    ));
    for (p, s) in [(0, 0), (39, 0), (5, -1), (5, 6)] {
        assert!(matches!(parse("1", p, s), Err(IrError::InvalidDecimal(_))));
    }
}
