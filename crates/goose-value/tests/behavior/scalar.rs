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

use goose_types::DataType;
use goose_types::temporal::format_timestamp_micros;
use goose_value::ScalarValue;
use goose_value::decode_hex_into;

#[test]
fn hex_decoder_accepts_only_pairs_of_ascii_hex_digits() {
    let mut bytes = Vec::new();
    for byte in u8::MIN..=u8::MAX {
        for text in [format!("{byte:02X}"), format!("{byte:02x}")] {
            decode_hex_into(&text, &mut bytes).unwrap();
            assert_eq!(bytes, [byte]);
        }
    }
    for text in ["0", "0g", "G0", "ff+1", "é"] {
        assert!(decode_hex_into(text, &mut bytes).is_err());
    }
    decode_hex_into("", &mut bytes).unwrap();
    assert!(bytes.is_empty());
}

#[test]
fn integer_text_casts_separate_malformed_input_from_out_of_range_numbers() {
    use goose_common::ErrorCode;
    let cast = |text: &str, target: DataType| {
        ScalarValue::Utf8(text.to_owned())
            .cast_to(&target)
            .map_err(|error| error.code())
    };
    for (text, target, expected) in [
        (" -0 ", DataType::UInt8, Err(ErrorCode::TypeMismatch)),
        ("-000", DataType::UInt64, Err(ErrorCode::TypeMismatch)),
        ("+7", DataType::UInt16, Ok(ScalarValue::UInt16(7))),
        ("-128", DataType::Int8, Ok(ScalarValue::Int8(-128))),
        ("-1", DataType::UInt32, Err(ErrorCode::TypeMismatch)),
        ("128", DataType::Int8, Err(ErrorCode::Overflow)),
        ("300x", DataType::Int8, Err(ErrorCode::TypeMismatch)),
        (
            "99999999999999999999z",
            DataType::Int64,
            Err(ErrorCode::TypeMismatch),
        ),
        ("1_000", DataType::Int32, Err(ErrorCode::TypeMismatch)),
        ("-", DataType::Int32, Err(ErrorCode::TypeMismatch)),
        ("+-1", DataType::Int32, Err(ErrorCode::TypeMismatch)),
        ("", DataType::UInt8, Err(ErrorCode::TypeMismatch)),
    ] {
        assert_eq!(cast(text, target.clone()), expected, "{text:?} AS {target}");
    }
}

#[test]
fn timestamp_text_keeps_negative_and_fractional_microseconds_exact() {
    for (micros, expected) in [
        (0, "1970-01-01 00:00:00"),
        (100_020, "1970-01-01 00:00:00.10002"),
        (-1, "1969-12-31 23:59:59.999999"),
        (-1_500_000, "1969-12-31 23:59:58.5"),
        (i64::MIN, "-290308-12-21 19:59:05.224192"),
        (i64::MAX, "+294247-01-10 04:00:54.775807"),
    ] {
        assert_eq!(format_timestamp_micros(micros), expected);
        assert_eq!(ScalarValue::TimestampMicros(micros).to_string(), expected);
        let mut builder = goose_variant::VariantBuilder::with_capacity(16);
        builder.add_timestamp_micros(micros);
        let variant = builder.finish().unwrap();
        assert_eq!(variant.to_json_string(), format!("\"{expected}\""));
        assert_eq!(
            variant.as_ref().to_display_string().as_deref(),
            Some(expected)
        );
    }
}

#[test]
fn scalar_float_eq_ord_and_exact_i64_f64_comparison() {
    let neg_nan = ScalarValue::Float64(f64::from_bits(0xfff8_0000_0000_0001));
    let pos_nan = ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0002));
    let inf = ScalarValue::Float64(f64::INFINITY);
    let neg_inf = ScalarValue::Float64(f64::NEG_INFINITY);
    assert_eq!(neg_nan, pos_nan);
    assert!(neg_nan.structural_eq(&neg_nan));
    assert!(!neg_nan.structural_eq(&pos_nan));
    assert_eq!(neg_nan.cmp(&pos_nan), Ordering::Equal);
    assert_eq!(neg_nan.cmp(&inf), Ordering::Greater);
    assert_eq!(neg_nan.cmp(&neg_inf), Ordering::Greater);
    assert_eq!(
        ScalarValue::Float32(-f32::NAN).cmp(&ScalarValue::Float32(f32::NAN)),
        Ordering::Equal
    );
    assert_eq!(
        ScalarValue::Float64(-0.0).cmp(&ScalarValue::Float64(0.0)),
        Ordering::Equal
    );

    let exact_p1 = ScalarValue::Int64((1i64 << 53) + 1);
    let f = ScalarValue::Float64((1i64 << 53) as f64);
    assert_eq!(exact_p1.sql_partial_cmp(&f), Some(Ordering::Greater));
    assert_eq!(f.sql_partial_cmp(&exact_p1), Some(Ordering::Less));
}
