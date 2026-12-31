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

//! Adversarial edge cases for the vectorized decimal, temporal, UTF-8 string, LIKE,
//! regex and Variant kernels, exercised through the public registry entry points.
//!
//! Every kernel must agree with its own single-row result regardless of the physical
//! layout of its inputs (flat, sliced at a non-zero offset, dictionary, constant), and
//! a lane outside the selection must never raise an error or produce a value.

use goose_function::FuncRegistry;
use goose_function::FunctionError;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::PathSegment;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::VariantPath;
use goose_ir::days_from_civil;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

type Eval = exn::Result<Vector, FunctionError>;

fn reg() -> &'static FuncRegistry {
    FuncRegistry::get()
}

fn column(dt: &DataType, values: &[ScalarValue]) -> Vector {
    Vector::from_scalars(dt, values).expect("column")
}

fn single(value: &ScalarValue) -> Vector {
    column(&value.data_type(), std::slice::from_ref(value))
}

fn dec(coefficient: i128, p: u8, s: i8) -> ScalarValue {
    ScalarValue::Decimal128(coefficient, p, s)
}

fn utf8(s: &str) -> ScalarValue {
    ScalarValue::Utf8(s.to_owned())
}

fn int(v: i64) -> ScalarValue {
    ScalarValue::Int64(v)
}

fn date(y: i32, m: u32, d: u32) -> ScalarValue {
    ScalarValue::Date32(days_from_civil(y, m, d))
}

fn ts(us: i64) -> ScalarValue {
    ScalarValue::TimestampMicros(us)
}

fn selection(bits: &[bool]) -> SelectivityVector {
    SelectivityVector::from_bitmap(Bitmap::from_bools(bits))
}

/// Evaluates a binary operator on one flat row, and checks that a constant fold agrees.
fn binary(op: BinaryOp, l: ScalarValue, r: ScalarValue, out: &DataType) -> Option<ScalarValue> {
    let flat = reg()
        .eval_binary(op, &single(&l), &single(&r), None, out)
        .ok()
        .map(|v| v.get_scalar(0));
    let folded = reg()
        .eval_binary(
            op,
            &Vector::new_constant(l.clone(), 1),
            &Vector::new_constant(r.clone(), 1),
            None,
            out,
        )
        .ok()
        .map(|v| v.get_scalar(0));
    assert_eq!(flat, folded, "{l:?} {op} {r:?}: flat and constant disagree");
    flat
}

/// Evaluates a scalar function on one flat row, and checks that a constant fold agrees.
fn call(func: ScalarFunc, args: &[ScalarValue], out: &DataType) -> Option<ScalarValue> {
    let flat: Vec<Vector> = args.iter().map(single).collect();
    let flat: Vec<&Vector> = flat.iter().collect();
    let result = reg()
        .eval_scalar(func, &flat, None, out, 1)
        .ok()
        .map(|v| v.get_scalar(0));
    let folded: Vec<Vector> = args
        .iter()
        .map(|a| Vector::new_constant(a.clone(), 1))
        .collect();
    let folded: Vec<&Vector> = folded.iter().collect();
    let constant = reg()
        .eval_scalar(func, &folded, None, out, 1)
        .ok()
        .map(|v| v.get_scalar(0));
    assert_eq!(
        result, constant,
        "{func}({args:?}): flat and constant disagree"
    );
    result
}

fn call_text(func: ScalarFunc, args: &[ScalarValue]) -> Option<String> {
    call(func, args, &DataType::Utf8).map(|v| match v {
        ScalarValue::Utf8(s) => s,
        other => panic!("{func} returned {other:?}"),
    })
}

/// Casts one value. `None` means CAST failed; the TRY_CAST result must then be NULL,
/// and must equal the CAST result otherwise. Flat and constant inputs must agree.
fn cast(value: ScalarValue, target: &DataType) -> Option<ScalarValue> {
    let input = single(&value);
    let flat = reg()
        .eval_cast(&input, None, target)
        .ok()
        .map(|v| v.get_scalar(0));
    let folded = reg()
        .eval_cast(&Vector::new_constant(value.clone(), 1), None, target)
        .ok()
        .map(|v| v.get_scalar(0));
    assert_eq!(
        flat, folded,
        "CAST({value:?} AS {target}): flat and constant disagree"
    );
    let tried = reg()
        .eval_try_cast(&input, None, target)
        .expect("TRY_CAST never fails")
        .get_scalar(0);
    match &flat {
        Some(v) => assert_eq!(&tried, v, "TRY_CAST({value:?} AS {target})"),
        None => assert!(
            tried.is_null(),
            "TRY_CAST({value:?} AS {target}) = {tried:?}"
        ),
    }
    flat
}

fn cast_text(text: &str, target: &DataType) -> Option<ScalarValue> {
    cast(utf8(text), target)
}

// ------------------------------------------------------------------ decimal

#[test]
fn decimal_arithmetic_checks_precision_38_and_wide_intermediates() {
    let max = 10i128.pow(38) - 1;
    let d38 = DataType::Decimal(38, 0);
    assert_eq!(
        binary(BinaryOp::Add, dec(max, 38, 0), dec(1, 38, 0), &d38),
        None
    );
    assert_eq!(
        binary(BinaryOp::Sub, dec(-max, 38, 0), dec(1, 38, 0), &d38),
        None
    );
    assert_eq!(
        binary(BinaryOp::Sub, dec(max, 38, 0), dec(max, 38, 0), &d38),
        Some(dec(0, 38, 0))
    );
    assert_eq!(
        binary(BinaryOp::Mul, dec(max, 38, 0), int(-1), &d38),
        Some(dec(-max, 38, 0))
    );
    // Aligning the scales of the operands needs more than 128 bits.
    assert_eq!(
        binary(
            BinaryOp::Sub,
            dec(max, 38, 0),
            dec(max, 38, 2),
            &DataType::Decimal(38, 2)
        ),
        None
    );
    // The exact 76-digit product is rounded back to 38 digits, half away from zero.
    let d3838 = DataType::Decimal(38, 38);
    assert_eq!(
        binary(BinaryOp::Mul, dec(max, 38, 38), dec(max, 38, 38), &d3838),
        Some(dec(max - 1, 38, 38))
    );
    assert_eq!(
        binary(BinaryOp::Mul, dec(-max, 38, 38), dec(max, 38, 38), &d3838),
        Some(dec(1 - max, 38, 38))
    );
    assert_eq!(
        binary(
            BinaryOp::Add,
            dec(5, 2, 1),
            int(i64::MAX),
            &DataType::Decimal(21, 1)
        ),
        Some(dec(92_233_720_368_547_758_075, 21, 1))
    );
}

#[test]
fn decimal_division_and_modulo_truncate_toward_zero() {
    let d31 = DataType::Decimal(3, 1);
    let d380 = DataType::Decimal(38, 0);
    // -7.5 % 2.0 = -1.5 and 7.5 % -2.0 = 1.5: the remainder takes the dividend's sign.
    assert_eq!(
        binary(BinaryOp::Mod, dec(-75, 3, 1), dec(20, 3, 1), &d31),
        Some(dec(-15, 3, 1))
    );
    assert_eq!(
        binary(BinaryOp::Mod, dec(75, 3, 1), dec(-20, 3, 1), &d31),
        Some(dec(15, 3, 1))
    );
    // -7 % 2.5 rescales the dividend: -7.0 - (-2 * 2.5) = -2.0.
    assert_eq!(
        binary(BinaryOp::Mod, dec(-7, 3, 0), dec(25, 3, 1), &d31),
        Some(dec(-20, 3, 1))
    );
    assert_eq!(
        binary(BinaryOp::IntDiv, dec(-75, 3, 1), dec(20, 3, 1), &d380),
        Some(dec(-3, 38, 0))
    );
    assert_eq!(
        binary(BinaryOp::IntDiv, dec(-7, 3, 0), dec(25, 3, 1), &d380),
        Some(dec(-2, 38, 0))
    );
    // max / 1e-38 needs 76 digits.
    assert_eq!(
        binary(
            BinaryOp::IntDiv,
            dec(10i128.pow(38) - 1, 38, 0),
            dec(1, 38, 38),
            &d380
        ),
        None
    );
    assert_eq!(
        binary(
            BinaryOp::Div,
            dec(-75, 3, 1),
            dec(20, 3, 1),
            &DataType::Float64
        ),
        Some(ScalarValue::Float64(-3.75))
    );
    for zero in [dec(0, 3, 1), int(0)] {
        assert_eq!(
            binary(
                BinaryOp::Div,
                dec(-75, 3, 1),
                zero.clone(),
                &DataType::Float64
            ),
            None
        );
        assert_eq!(
            binary(BinaryOp::Mod, dec(-75, 3, 1), zero.clone(), &d31),
            None
        );
        assert_eq!(binary(BinaryOp::IntDiv, dec(-75, 3, 1), zero, &d380), None);
    }
    // A floating-point divisor keeps IEEE semantics.
    assert_eq!(
        binary(
            BinaryOp::Div,
            dec(1, 3, 1),
            ScalarValue::Float64(0.0),
            &DataType::Float64
        ),
        Some(ScalarValue::Float64(f64::INFINITY))
    );
    // Integer division and remainder at the signed minimum.
    let i64t = DataType::Int64;
    assert_eq!(
        binary(BinaryOp::IntDiv, int(i64::MIN), int(-1), &i64t),
        None
    );
    assert_eq!(
        binary(BinaryOp::Mod, int(i64::MIN), int(-1), &i64t),
        Some(int(0))
    );
    assert_eq!(binary(BinaryOp::Mod, int(-7), int(2), &i64t), Some(int(-1)));
    assert_eq!(
        binary(BinaryOp::IntDiv, int(-7), int(2), &i64t),
        Some(int(-3))
    );
    assert_eq!(
        binary(
            BinaryOp::IntDiv,
            ScalarValue::Int8(-128),
            ScalarValue::Int8(-1),
            &DataType::Int8
        ),
        None
    );
    assert_eq!(
        binary(BinaryOp::Div, int(i64::MIN), int(-1), &DataType::Float64),
        Some(ScalarValue::Float64(2f64.powi(63)))
    );
}

#[test]
fn decimal_floor_ceil_trunc_round_on_negative_values() {
    let cases: [(ScalarFunc, i128, i128); 9] = [
        (ScalarFunc::Floor, -15, -2),
        (ScalarFunc::Floor, -10, -1),
        (ScalarFunc::Floor, 15, 1),
        (ScalarFunc::Ceil, -15, -1),
        (ScalarFunc::Ceil, 15, 2),
        (ScalarFunc::Ceil, -10, -1),
        (ScalarFunc::Trunc, -15, -1),
        (ScalarFunc::Trunc, 15, 1),
        (ScalarFunc::Trunc, -10, -1),
    ];
    for (func, input, expected) in cases {
        assert_eq!(
            call(func, &[dec(input, 3, 1)], &DataType::Decimal(3, 0)),
            Some(dec(expected, 3, 0)),
            "{func}({input}e-1)"
        );
    }
    // Pure fractions at scale == precision.
    let d30 = DataType::Decimal(3, 0);
    assert_eq!(
        call(ScalarFunc::Floor, &[dec(-1, 3, 3)], &d30),
        Some(dec(-1, 3, 0))
    );
    assert_eq!(
        call(ScalarFunc::Ceil, &[dec(999, 3, 3)], &d30),
        Some(dec(1, 3, 0))
    );
    assert_eq!(
        call(ScalarFunc::Ceil, &[dec(-999, 3, 3)], &d30),
        Some(dec(0, 3, 0))
    );
    assert_eq!(
        call(ScalarFunc::Trunc, &[dec(-999, 3, 3)], &d30),
        Some(dec(0, 3, 0))
    );

    // ROUND is half away from zero in both directions.
    let round = |v: ScalarValue, digits: i64, out: &DataType| {
        call(ScalarFunc::Round, &[v, int(digits)], out)
    };
    assert_eq!(round(dec(-15, 3, 1), 0, &d30), Some(dec(-2, 3, 0)));
    assert_eq!(round(dec(-25, 3, 1), 0, &d30), Some(dec(-3, 3, 0)));
    assert_eq!(
        round(dec(-1255, 5, 3), 2, &DataType::Decimal(5, 2)),
        Some(dec(-126, 5, 2))
    );
    assert_eq!(round(dec(-149, 3, 0), -2, &d30), Some(dec(-100, 3, 0)));
    assert_eq!(round(dec(-150, 3, 0), -2, &d30), Some(dec(-200, 3, 0)));
    assert_eq!(round(dec(5, 3, 0), i64::MIN, &d30), Some(dec(0, 3, 0)));
    assert_eq!(round(dec(5, 3, 0), i64::MAX, &d30), Some(dec(5, 3, 0)));
    // Rounding 999 to tens needs a fourth digit.
    assert_eq!(round(dec(999, 3, 0), -1, &d30), None);
    let f64t = DataType::Float64;
    assert_eq!(
        round(ScalarValue::Float64(-2.5), 0, &f64t),
        Some(ScalarValue::Float64(-3.0))
    );
    assert_eq!(
        round(ScalarValue::Float64(-125.0), -1, &f64t),
        Some(ScalarValue::Float64(-130.0))
    );
    assert_eq!(
        round(ScalarValue::Float64(0.1), i64::MIN, &f64t),
        Some(ScalarValue::Float64(0.0))
    );
    assert_eq!(round(int(i64::MAX), -1, &DataType::Int64), None);
    assert_eq!(round(int(i64::MIN), -1, &DataType::Int64), None);
    assert_eq!(
        round(ScalarValue::Int8(-125), -1, &DataType::Int8),
        None,
        "-130 does not fit TINYINT"
    );
    assert_eq!(
        round(ScalarValue::Int8(-125), -39, &DataType::Int8),
        Some(ScalarValue::Int8(0))
    );
    assert_eq!(
        call(ScalarFunc::Abs, &[int(i64::MIN)], &DataType::Int64),
        None
    );
}

#[test]
fn utf8_to_decimal_accepts_sql_numeric_text_only() {
    let d104 = DataType::Decimal(10, 4);
    let ok = |text: &str, coefficient: i128| {
        assert_eq!(
            cast_text(text, &d104),
            Some(dec(coefficient, 10, 4)),
            "{text:?}"
        );
    };
    ok("  1.5  ", 15_000);
    ok("\u{a0}1.5", 15_000);
    ok("+.5", 5_000);
    ok("-5.", -50_000);
    ok("1.5e-3", 15);
    ok("1.5E+3", 15_000_000);
    ok("1e-5", 0);
    ok("0.00005", 1);
    ok("-0.00005", -1);
    ok("99999.99995", 1_000_000_000);
    ok("999999.9999", 9_999_999_999);
    ok("1e-2147483648", 0);
    // Exponents beyond 32 bits still denote zero or an overflow.
    ok("0e99999999999", 0);
    ok("1e-99999999999999999999", 0);
    ok("-0", 0);
    for bad in [
        "", " ", ".", "+", "-", "--1", "1.2.3", "1_0", "0x10", "1e", "1e+", "1e+-5", "1e5.5",
        "NaN", "inf", "١٢", "１", "1 0",
    ] {
        assert_eq!(cast_text(bad, &d104), None, "{bad:?}");
    }
    for overflow in ["1e2147483647", "1e99999999999", "1000000", "-999999.99995"] {
        assert_eq!(cast_text(overflow, &d104), None, "{overflow:?}");
        let error = reg()
            .eval_cast(&single(&utf8(overflow)), None, &d104)
            .expect_err(overflow);
        assert_eq!(error.code, ErrorCode::Overflow, "{overflow:?}");
    }
    let error = reg()
        .eval_cast(&single(&utf8("1e+-5")), None, &d104)
        .expect_err("malformed exponent");
    assert_ne!(error.code, ErrorCode::Overflow);
}

#[test]
fn float_and_decimal_casts_reject_non_finite_and_out_of_range_values() {
    let d104 = DataType::Decimal(10, 4);
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e300] {
        assert_eq!(cast(ScalarValue::Float64(value), &d104), None, "{value}");
    }
    assert_eq!(cast(ScalarValue::Float64(-0.0), &d104), Some(dec(0, 10, 4)));
    assert_eq!(
        cast(ScalarValue::Float64(1e-300), &d104),
        Some(dec(0, 10, 4))
    );
    assert_eq!(cast(ScalarValue::Float64(5e-5), &d104), Some(dec(1, 10, 4)));
    assert_eq!(
        cast(ScalarValue::Float64(-5e-5), &d104),
        Some(dec(-1, 10, 4))
    );
    assert_eq!(
        cast(ScalarValue::Float32(0.1), &d104),
        Some(dec(1_000, 10, 4))
    );
    // The nearest double lies just below the exclusive precision bound.
    let d38 = DataType::Decimal(38, 0);
    assert_eq!(
        cast(ScalarValue::Float64(1e38), &d38),
        Some(dec(1e38_f64 as i128, 38, 0))
    );
    assert_eq!(cast(ScalarValue::Float64(1e38_f64.next_up()), &d38), None);

    // Decimal -> integer rounds half away from zero, then checks the range.
    let i8t = DataType::Int8;
    assert_eq!(cast(dec(1274, 5, 1), &i8t), Some(ScalarValue::Int8(127)));
    assert_eq!(cast(dec(1275, 5, 1), &i8t), None);
    assert_eq!(cast(dec(-1284, 5, 1), &i8t), Some(ScalarValue::Int8(-128)));
    assert_eq!(cast(dec(-1285, 5, 1), &i8t), None);
    assert_eq!(cast(dec(-5, 5, 1), &i8t), Some(ScalarValue::Int8(-1)));
    assert_eq!(cast(dec(-4, 5, 1), &i8t), Some(ScalarValue::Int8(0)));
    let u64t = DataType::UInt64;
    assert_eq!(cast(dec(-4, 5, 1), &u64t), Some(ScalarValue::UInt64(0)));
    assert_eq!(cast(dec(-5, 5, 1), &u64t), None);
    assert_eq!(cast(dec(10i128.pow(38) - 1, 38, 0), &u64t), None);
    assert_eq!(
        cast(dec(1275, 5, 1), &DataType::Float32),
        Some(ScalarValue::Float32(127.5))
    );
    assert_eq!(
        cast(dec(-(10i128.pow(38) - 1), 38, 38), &DataType::Float32),
        Some(ScalarValue::Float32(-1.0))
    );

    // Float -> integer: NaN and values that round outside the range fail.
    for target in [
        DataType::Int8,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt64,
    ] {
        assert_eq!(cast(ScalarValue::Float64(f64::NAN), &target), None);
        assert_eq!(cast(ScalarValue::Float64(2f64.powi(64)), &target), None);
    }
    assert_eq!(cast(ScalarValue::Float64(127.5), &i8t), None);
    assert_eq!(cast(ScalarValue::Float64(-0.5), &u64t), None);
    assert_eq!(
        cast(ScalarValue::Float64(-0.4), &u64t),
        Some(ScalarValue::UInt64(0))
    );
    assert_eq!(
        cast(ScalarValue::Float64(2f64.powi(63)), &DataType::Int64),
        None
    );
    assert_eq!(
        cast(ScalarValue::Float64(-(2f64.powi(63))), &DataType::Int64),
        Some(int(i64::MIN))
    );
    for (text, target) in [("-0", &u64t), ("128", &i8t), ("5.0", &i8t), ("٣", &i8t)] {
        assert_eq!(cast_text(text, target), None, "{text:?} AS {target}");
    }
    assert_eq!(cast_text(" -5 ", &i8t), Some(ScalarValue::Int8(-5)));
}

// ------------------------------------------------------------------ temporal

#[test]
fn leap_years_and_extreme_dates_round_trip_through_text() {
    for (y, m, d) in [
        (1900, 2, 28),
        (2000, 2, 29),
        (2024, 2, 29),
        (2100, 2, 28),
        (1, 1, 1),
        (9999, 12, 31),
    ] {
        let text = format!("{y:04}-{m:02}-{d:02}");
        assert_eq!(cast_text(&text, &DataType::Date32), Some(date(y, m, d)));
        assert_eq!(cast(date(y, m, d), &DataType::Utf8), Some(utf8(&text)));
    }
    for invalid in [
        "1900-02-29",
        "2100-02-29",
        "2023-02-29",
        "2023-02-30",
        "2023-13-01",
        "",
        "2024/01/01",
        "2024-01-01x",
        "２０２４-01-01",
        "🦀",
    ] {
        assert_eq!(cast_text(invalid, &DataType::Date32), None, "{invalid:?}");
        assert_eq!(
            cast_text(invalid, &DataType::TimestampMicros),
            None,
            "{invalid:?}"
        );
    }
    assert_eq!(
        cast_text(" 2024-01-01 ", &DataType::Date32),
        Some(date(2024, 1, 1))
    );
    assert_eq!(
        cast(ts(-1), &DataType::Utf8),
        Some(utf8("1969-12-31 23:59:59.999999"))
    );
    assert_eq!(cast(ts(-1), &DataType::Date32), Some(date(1969, 12, 31)));
    assert_eq!(
        cast_text("2024-01-01 23:59:60", &DataType::TimestampMicros),
        None
    );
    assert_eq!(
        cast_text("2024-01-01 10:00:00+05:00", &DataType::TimestampMicros),
        Some(ts(1_704_085_200_000_000))
    );
}

#[test]
fn date_add_clamps_month_ends_and_rejects_overflow() {
    let add = |unit: &str, n: i64, value: ScalarValue, out: &DataType| {
        call(ScalarFunc::DateAdd, &[utf8(unit), int(n), value], out)
    };
    let d = DataType::Date32;
    assert_eq!(
        add("month", 1, date(2024, 1, 31), &d),
        Some(date(2024, 2, 29))
    );
    assert_eq!(
        add("month", 1, date(2023, 1, 31), &d),
        Some(date(2023, 2, 28))
    );
    assert_eq!(
        add("year", 1, date(2024, 2, 29), &d),
        Some(date(2025, 2, 28))
    );
    assert_eq!(
        add("month", -1, date(2024, 3, 31), &d),
        Some(date(2024, 2, 29))
    );
    assert_eq!(
        add("quarter", 1, date(2023, 11, 30), &d),
        Some(date(2024, 2, 29))
    );
    assert_eq!(
        add("week", -1, date(1970, 1, 3), &d),
        Some(date(1969, 12, 27))
    );
    assert_eq!(add("year", -1, date(1, 1, 1), &d), Some(date(0, 1, 1)));
    assert_eq!(
        add("day", 1, date(9999, 12, 31), &d),
        Some(date(10000, 1, 1))
    );
    for (unit, n) in [
        ("month", i64::MAX),
        ("month", i64::MIN),
        ("day", i64::MIN),
        ("year", i64::MAX),
    ] {
        assert_eq!(add(unit, n, date(2024, 1, 1), &d), None, "{unit} {n}");
    }
    let t = DataType::TimestampMicros;
    // Month arithmetic keeps the time of day before the epoch.
    assert_eq!(add("month", 1, ts(-1), &t), Some(ts(2_678_399_999_999)));
    assert_eq!(add("microsecond", -1, ts(0), &t), Some(ts(-1)));
    assert_eq!(add("hour", i64::MAX, ts(0), &t), None);
    assert_eq!(add("second", i64::MIN, ts(-1), &t), None);
    assert_eq!(add("millisecond", -1, ts(i64::MIN + 500), &t), None);
}

#[test]
fn date_trunc_and_extract_floor_negative_timestamps() {
    const DAY: i64 = 86_400_000_000;
    let trunc = |unit: &str, us: i64| {
        call(
            ScalarFunc::DateTrunc,
            &[utf8(unit), ts(us)],
            &DataType::TimestampMicros,
        )
    };
    assert_eq!(trunc("microsecond", -1), Some(ts(-1)));
    assert_eq!(trunc("millisecond", -1), Some(ts(-1_000)));
    assert_eq!(trunc("second", -1), Some(ts(-1_000_000)));
    assert_eq!(trunc("minute", -1), Some(ts(-60_000_000)));
    assert_eq!(trunc("hour", -1), Some(ts(-3_600_000_000)));
    assert_eq!(trunc("day", -1), Some(ts(-DAY)));
    // 1969-12-29 is the Monday before the epoch.
    assert_eq!(trunc("week", -1), Some(ts(-3 * DAY)));
    assert_eq!(trunc("month", -1), Some(ts(-31 * DAY)));
    assert_eq!(trunc("quarter", -1), Some(ts(-92 * DAY)));
    assert_eq!(trunc("year", -1), Some(ts(-365 * DAY)));
    for unit in ["millisecond", "second", "day", "week", "month", "year"] {
        assert_eq!(
            trunc(unit, i64::MIN),
            None,
            "{unit} below the representable range"
        );
    }
    assert_eq!(trunc("fortnight", 0), None);

    let part = |name: &str, value: ScalarValue| {
        call(ScalarFunc::DatePart, &[utf8(name), value], &DataType::Int64)
    };
    for (name, expected) in [
        ("year", 1969),
        ("quarter", 4),
        ("month", 12),
        ("day", 31),
        ("dow", 3),
        ("isodow", 3),
        ("doy", 365),
        ("week", 1),
        ("hour", 23),
        ("minute", 59),
        ("second", 59),
        ("millisecond", 59_999),
        ("microsecond", 59_999_999),
    ] {
        assert_eq!(part(name, ts(-1)), Some(int(expected)), "{name} of -1us");
    }
    // 1900 is not a leap year: 1900-02-28 is day 59 of ISO week 9, a Wednesday.
    for (name, expected) in [("doy", 59), ("week", 9), ("dow", 3), ("year", 1900)] {
        assert_eq!(part(name, date(1900, 2, 28)), Some(int(expected)), "{name}");
    }
    assert_eq!(part("isoyear", ts(0)), None);
    assert_eq!(
        call(ScalarFunc::ExtractEpoch, &[ts(-1)], &DataType::Float64),
        Some(ScalarValue::Float64(-1e-6))
    );
    assert_eq!(
        call(
            ScalarFunc::ExtractEpoch,
            &[date(1, 1, 1)],
            &DataType::Float64
        ),
        Some(ScalarValue::Float64(-62_135_596_800.0))
    );
    assert_eq!(
        call(
            ScalarFunc::ExtractYear,
            &[date(-1, 12, 31)],
            &DataType::Int32
        ),
        Some(ScalarValue::Int32(-1))
    );
}

#[test]
fn date_diff_counts_boundaries_across_years_and_leap_days() {
    let diff = |unit: &str, a: ScalarValue, b: ScalarValue| {
        call(ScalarFunc::DateDiff, &[utf8(unit), a, b], &DataType::Int64)
    };
    for (unit, expected) in [
        ("year", 1),
        ("quarter", 1),
        ("month", 1),
        ("week", 1),
        ("day", 1),
        ("hour", 24),
    ] {
        assert_eq!(
            diff(unit, date(2023, 12, 31), date(2024, 1, 1)),
            Some(int(expected)),
            "{unit}"
        );
    }
    for (unit, expected) in [
        ("year", 0),
        ("month", -1),
        ("week", 0),
        ("day", -2),
        ("microsecond", -172_800_000_000),
    ] {
        assert_eq!(
            diff(unit, date(2024, 3, 1), date(2024, 2, 28)),
            Some(int(expected)),
            "{unit}"
        );
    }
    assert_eq!(
        diff("day", ts(i64::MIN), ts(i64::MAX)),
        Some(int(213_503_983))
    );
    assert_eq!(diff("microsecond", ts(i64::MIN), ts(i64::MAX)), None);
}

#[test]
fn strptime_and_unix_time_reject_impossible_inputs() {
    let t = DataType::TimestampMicros;
    let fmt = utf8("%Y-%m-%d %H:%M:%S.%f");
    assert_eq!(
        call(
            ScalarFunc::Strptime,
            &[utf8("1969-12-31 23:59:59.999999"), fmt.clone()],
            &t
        ),
        Some(ts(-1))
    );
    assert_eq!(
        call(ScalarFunc::Strftime, &[ts(-1), fmt], &DataType::Utf8),
        Some(utf8("1969-12-31 23:59:59.999999"))
    );
    for input in ["2024-02-30", "2024", "2024-01-01extra"] {
        let args = [utf8(input), utf8("%Y-%m-%d")];
        assert_eq!(call(ScalarFunc::Strptime, &args, &t), None, "{input}");
        assert_eq!(
            call(ScalarFunc::TryStrptime, &args, &t),
            Some(ScalarValue::Null(t.clone()))
        );
    }
    assert_eq!(
        call(
            ScalarFunc::Strftime,
            &[date(2024, 1, 1), utf8("中%Y🦀%")],
            &DataType::Utf8
        ),
        None
    );
    assert_eq!(
        call(ScalarFunc::Strptime, &[utf8("中2024"), utf8("中%Y")], &t),
        Some(ts(1_704_067_200_000_000))
    );
    for value in [
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Float64(1e19),
        int(i64::MAX),
    ] {
        assert_eq!(
            call(ScalarFunc::FromUnixtime, std::slice::from_ref(&value), &t),
            None,
            "{value:?}"
        );
    }
    assert_eq!(
        call(ScalarFunc::FromUnixtime, &[ScalarValue::Float64(-1.5)], &t),
        Some(ts(-1_500_000))
    );
}

// ------------------------------------------------------------------ strings

const SAMPLE: &str = "🦀中文e\u{301}x";

#[test]
fn substring_counts_characters_and_saturates_extreme_bounds() {
    let sub = |start: i64, len: Option<i64>| {
        let mut args = vec![utf8(SAMPLE), int(start)];
        args.extend(len.map(int));
        call_text(ScalarFunc::Substring, &args).expect("SUBSTRING is total")
    };
    assert_eq!(sub(0, Some(2)), "🦀");
    assert_eq!(sub(2, Some(2)), "中文");
    assert_eq!(sub(-2, None), "\u{301}x");
    assert_eq!(sub(-1, Some(1)), "x");
    assert_eq!(sub(-10, Some(3)), "");
    assert_eq!(sub(3, Some(-2)), "🦀中");
    assert_eq!(sub(99, Some(1)), "");
    assert_eq!(sub(i64::MIN, None), SAMPLE);
    assert_eq!(sub(i64::MIN, Some(i64::MAX)), "🦀中文e\u{301}");
    assert_eq!(sub(i64::MAX, Some(i64::MAX)), "");
    assert_eq!(sub(1, Some(i64::MIN)), "");
    assert_eq!(sub(2, Some(i64::MAX)), "中文e\u{301}x");
}

#[test]
fn left_right_pad_repeat_and_split_part_handle_negative_and_huge_counts() {
    let text = |func, args: &[ScalarValue]| call_text(func, args);
    for (n, left, right) in [
        (-1, "🦀中", "中文"),
        (0, "", ""),
        (2, "🦀中", "中文"),
        (99, "🦀中文", "🦀中文"),
        (i64::MIN, "", ""),
        (i64::MAX, "🦀中文", "🦀中文"),
    ] {
        assert_eq!(
            text(ScalarFunc::Left, &[utf8("🦀中文"), int(n)]).as_deref(),
            Some(left),
            "LEFT {n}"
        );
        assert_eq!(
            text(ScalarFunc::Right, &[utf8("🦀中文"), int(n)]).as_deref(),
            Some(right),
            "RIGHT {n}"
        );
    }
    for n in [-1, i64::MIN] {
        assert_eq!(
            text(ScalarFunc::Repeat, &[utf8("🦀"), int(n)]).as_deref(),
            Some("")
        );
        assert_eq!(
            text(ScalarFunc::Lpad, &[utf8("🦀中文"), int(n), utf8("ab")]).as_deref(),
            Some("")
        );
    }
    // Output larger than the string limit is an error, not an allocation attempt.
    assert_eq!(text(ScalarFunc::Repeat, &[utf8("🦀"), int(i64::MAX)]), None);
    assert_eq!(
        text(ScalarFunc::Lpad, &[utf8("🦀"), int(i64::MAX), utf8("ab")]),
        None
    );
    assert_eq!(
        text(ScalarFunc::Rpad, &[utf8("🦀"), int(i64::MAX), utf8("中")]),
        None
    );
    // An empty string or pad never grows.
    assert_eq!(
        text(ScalarFunc::Repeat, &[utf8(""), int(i64::MAX)]).as_deref(),
        Some("")
    );
    assert_eq!(
        text(ScalarFunc::Rpad, &[utf8("🦀中文"), int(i64::MAX), utf8("")]).as_deref(),
        Some("🦀中文")
    );
    // Padding and truncation count characters; a partial pad stops on a character.
    assert_eq!(
        text(ScalarFunc::Lpad, &[utf8("🦀中文"), int(2), utf8("ab")]).as_deref(),
        Some("🦀中")
    );
    assert_eq!(
        text(ScalarFunc::Lpad, &[utf8("a"), int(4), utf8("🦀x")]).as_deref(),
        Some("🦀x🦀a")
    );
    assert_eq!(
        text(ScalarFunc::Rpad, &[utf8("a"), int(3), utf8("中文")]).as_deref(),
        Some("a中文")
    );

    let part = |s: &str, d: &str, n: i64| text(ScalarFunc::SplitPart, &[utf8(s), utf8(d), int(n)]);
    assert_eq!(part("a🦀b🦀c", "🦀", 2).as_deref(), Some("b"));
    assert_eq!(part("a🦀b🦀c", "🦀", -1).as_deref(), Some("c"));
    for n in [0, 99, i64::MIN, i64::MAX] {
        assert_eq!(
            part("a🦀b🦀c", "🦀", n).as_deref(),
            Some(""),
            "SPLIT_PART {n}"
        );
    }
    assert_eq!(part("abc", "", 1).as_deref(), Some("abc"));
    assert_eq!(part("abc", "", -1).as_deref(), Some("abc"));
    assert_eq!(part("abc", "", 2).as_deref(), Some(""));
}

#[test]
fn unicode_code_points() {
    use ScalarFunc::Ascii;
    use ScalarFunc::Chr;
    for (s, n) in [
        ("", 0),
        ("ABC", 65),
        ("中文", 20013),
        ("\u{10ffff}", 0x10ffff),
    ] {
        let code = ScalarValue::Int32(n);
        assert_eq!(
            call(Ascii, &[utf8(s)], &DataType::Int32),
            Some(code.clone())
        );
        if n != 0 {
            assert_eq!(
                call(Chr, &[code], &DataType::Utf8),
                Some(ScalarValue::Utf8(s.chars().take(1).collect()))
            );
        }
    }
    let codes = column(
        &DataType::Int64,
        &[int(0), int(65), ScalarValue::Null(DataType::Int64)],
    );
    let mask = selection(&[false, true, true]);
    let text = reg()
        .eval_scalar(Chr, &[&codes], Some(&mask), &DataType::Utf8, 3)
        .unwrap();
    assert_eq!(text.get_scalar(1), utf8("A"));
    assert!(text.get_scalar(0).is_null() && text.get_scalar(2).is_null());
    for n in [0, -1, 0xd800, 0xdfff, 0x110000, i64::MAX] {
        assert_eq!(call(Chr, &[int(n)], &DataType::Utf8), None);
    }
}

#[test]
fn length_position_reverse_and_trim_use_characters() {
    let i64t = DataType::Int64;
    assert_eq!(
        call(ScalarFunc::Length, &[utf8("🦀中文e\u{301}")], &i64t),
        Some(ScalarValue::Int32(5))
    );
    assert_eq!(
        call(ScalarFunc::OctetLength, &[utf8("🦀中文e\u{301}")], &i64t),
        Some(ScalarValue::Int32(13))
    );
    assert_eq!(
        call(ScalarFunc::Strpos, &[utf8("中文🦀x"), utf8("x")], &i64t),
        Some(int(4))
    );
    assert_eq!(
        call(ScalarFunc::Strpos, &[utf8("中文🦀x"), utf8("🦀")], &i64t),
        Some(int(3))
    );
    assert_eq!(
        call(ScalarFunc::Strpos, &[utf8("中文🦀x"), utf8("")], &i64t),
        Some(int(1))
    );
    assert_eq!(
        call(ScalarFunc::Strpos, &[utf8("中文"), utf8("文中")], &i64t),
        Some(int(0))
    );
    assert_eq!(
        call_text(ScalarFunc::Reverse, &[utf8("🦀中文")]).as_deref(),
        Some("文中🦀")
    );
    assert_eq!(
        call_text(ScalarFunc::Trim, &[utf8("🦀中x中🦀"), utf8("🦀中")]).as_deref(),
        Some("x")
    );
    assert_eq!(
        call_text(ScalarFunc::Ltrim, &[utf8("🦀中x中🦀"), utf8("🦀")]).as_deref(),
        Some("中x中🦀")
    );
    assert_eq!(
        call_text(ScalarFunc::Rtrim, &[utf8("🦀中x中🦀"), utf8("")]).as_deref(),
        Some("🦀中x中🦀")
    );
    assert_eq!(
        call_text(ScalarFunc::Trim, &[utf8("\u{3000} a\u{a0}")]).as_deref(),
        Some("a")
    );
    assert_eq!(
        call_text(ScalarFunc::Upper, &[utf8("straße")]).as_deref(),
        Some("STRASSE")
    );
    assert_eq!(
        call_text(ScalarFunc::Replace, &[utf8("🦀🦀"), utf8(""), utf8("x")]).as_deref(),
        Some("🦀🦀")
    );
    assert_eq!(
        call(ScalarFunc::Unhex, &[utf8("4")], &DataType::Binary),
        None
    );
    assert_eq!(
        call(ScalarFunc::Unhex, &[utf8("zz")], &DataType::Binary),
        None
    );
}

fn like(text: &str, pattern: &str, escape: Option<&str>) -> Option<bool> {
    let mut args = vec![utf8(text), utf8(pattern)];
    args.extend(escape.map(utf8));
    call(ScalarFunc::Like, &args, &DataType::Boolean).map(|v| v == ScalarValue::Boolean(true))
}

#[test]
fn like_matches_characters_escapes_and_stays_linear() {
    assert_eq!(like("中文", "__", None), Some(true));
    assert_eq!(like("中文", "_", None), Some(false));
    assert_eq!(like("🦀", "%🦀%", None), Some(true));
    assert_eq!(like("", "%", None), Some(true));
    assert_eq!(like("", "_", None), Some(false));
    // A prefix and a suffix may not overlap.
    assert_eq!(like("abc", "ab%bc", None), Some(false));
    assert_eq!(like("abbc", "ab%bc", None), Some(true));
    // Without ESCAPE a backslash is an ordinary character.
    assert_eq!(like("a%b", "a\\%b", None), Some(false));
    assert_eq!(like("a\\xb", "a\\%b", None), Some(true));
    assert_eq!(like("a%b", "a#%b", Some("#")), Some(true));
    assert_eq!(like("axb", "a#%b", Some("#")), Some(false));
    assert_eq!(like("a_c", "a#_c", Some("#")), Some(true));
    assert_eq!(like("abc", "a#_c", Some("#")), Some(false));
    assert_eq!(like("中🦀", "中#🦀", Some("#")), Some(true));
    assert_eq!(like("ab", "ab#", Some("#")), None, "trailing escape");
    assert_eq!(like("ab", "ab", Some("##")), None, "multi-character escape");

    // Every pattern here would take exponential time in a backtracking matcher.
    let text = "a".repeat(10_000) + "b";
    for pattern in [
        "%a%a%a%a%a%a%a%a%a%a%c",
        "%a%a%a%a%a%a%a%a%a%a%_c",
        "%a_%a%a_%a%a%a%a%a%c",
        "_%a%a%a%a%a%a%a%a%c%",
    ] {
        assert_eq!(like(&text, pattern, None), Some(false), "{pattern}");
    }
    assert_eq!(like(&text, "%a%a%a%a%a%a%a%a%a%a%b", None), Some(true));
    assert_eq!(like(&text, "%a#%%b", Some("#")), Some(false));
}

#[test]
fn regex_errors_are_typed_and_empty_matches_advance_by_character() {
    let text = |args: &[ScalarValue]| call_text(ScalarFunc::RegexpReplace, args);
    assert_eq!(
        text(&[utf8("abc"), utf8(""), utf8("X"), utf8("g")]).as_deref(),
        Some("XaXbXcX")
    );
    assert_eq!(
        text(&[utf8("🦀中"), utf8(""), utf8("X"), utf8("g")]).as_deref(),
        Some("X🦀X中X")
    );
    assert_eq!(
        text(&[utf8("abc"), utf8("(b)"), utf8("\\1\\1$")]).as_deref(),
        Some("abb$c")
    );
    assert_eq!(
        text(&[utf8("abc"), utf8("b"), utf8("x"), utf8("z")]),
        None,
        "unknown flag"
    );
    let matches = |t: &str, p: &str| {
        call(
            ScalarFunc::RegexpMatches,
            &[utf8(t), utf8(p)],
            &DataType::Boolean,
        )
    };
    assert_eq!(matches("abc", "("), None);
    assert_eq!(matches("abc", ""), Some(ScalarValue::Boolean(true)));
    assert_eq!(
        matches(&"a".repeat(5_000), "(a*)*b"),
        Some(ScalarValue::Boolean(false))
    );
    let extract = |args: &[ScalarValue]| call_text(ScalarFunc::RegexpExtract, args);
    assert_eq!(extract(&[utf8("abc"), utf8("(x)?b")]).as_deref(), Some("b"));
    for group in [1, -1, i64::MAX, i64::MIN] {
        assert_eq!(
            extract(&[utf8("abc"), utf8("(x)?b"), int(group)]).as_deref(),
            Some("")
        );
    }
    // An invalid pattern on a row outside the selection raises nothing.
    let texts = column(&DataType::Utf8, &[utf8("abc"), utf8("abc")]);
    let patterns = column(&DataType::Utf8, &[utf8("b"), utf8("(")]);
    let out = reg()
        .eval_scalar(
            ScalarFunc::RegexpMatches,
            &[&texts, &patterns],
            Some(&selection(&[true, false])),
            &DataType::Boolean,
            2,
        )
        .expect("the invalid pattern is not selected");
    assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
    assert!(out.is_null(1));
}

// ------------------------------------------------------------------ variant

fn parse_json(text: &str) -> Vector {
    reg()
        .eval_scalar(
            ScalarFunc::TryParseJson,
            &[&single(&utf8(text))],
            None,
            &DataType::Variant,
            1,
        )
        .expect("TRY_PARSE_JSON")
}

fn try_variant_get(doc: &Vector, path: &str) -> Result<ScalarValue, ErrorCode> {
    let result = reg()
        .eval_scalar(
            ScalarFunc::VariantGetStr,
            &[doc, &single(&utf8(path))],
            None,
            &DataType::Utf8,
            1,
        )
        .map(|v| v.get_scalar(0))
        .map_err(|e| e.code);
    // The per-row path and the broadcast path must agree.
    let constant = reg()
        .eval_scalar(
            ScalarFunc::VariantGetStr,
            &[doc, &Vector::new_constant(utf8(path), 1)],
            None,
            &DataType::Utf8,
            1,
        )
        .map(|v| v.get_scalar(0))
        .map_err(|e| e.code);
    assert_eq!(result, constant, "{path}");
    result
}

fn variant_get(doc: &Vector, path: &str) -> ScalarValue {
    try_variant_get(doc, path).expect("valid VARIANT_GET_STR path")
}

#[test]
fn variant_paths_decode_escaped_quoted_keys() {
    let doc = parse_json(r#"{"é":1,"a\nb":2,"\t":3,"":4,"a.b":5,"a\"b":6,"a":7,"🦀":8,"c\\d":9}"#);
    // The last column records whether the strict JSON path grammar accepts the path.
    for (path, expected, strict_ok) in [
        (r#"$["é"]"#, "1", true),
        (r#"$["\u00e9"]"#, "1", true),
        (r#"$['\u00E9']"#, "1", true),
        (r#"$["a\nb"]"#, "2", true),
        (r#"$["\t"]"#, "3", true),
        (r#"$[""]"#, "4", true),
        (r#"$['a.b']"#, "5", true),
        (r#"$."a.b""#, "5", true),
        (r#"$["a\"b"]"#, "6", true),
        (r#"$."a\"b""#, "6", true),
        (r#"$['a"b']"#, "6", true),
        ("$.a", "7", true),
        ("a", "7", false),
        (r#"$["\uD83E\uDD80"]"#, "8", true),
        ("$.🦀", "8", false),
        (r#"$."c\\d""#, "9", true),
    ] {
        assert_eq!(variant_get(&doc, path), utf8(expected), "{path}");
        let strict = reg()
            .eval_scalar(
                ScalarFunc::JsonExtractScalar,
                &[&doc, &single(&utf8(path))],
                None,
                &DataType::Utf8,
                1,
            )
            .map(|v| v.get_scalar(0));
        if strict_ok {
            assert_eq!(strict.ok(), Some(utf8(expected)), "strict {path}");
        } else {
            assert!(strict.is_err(), "strict {path} should be rejected");
        }
    }
    assert_eq!(
        VariantPath::parse(r#"$["a\u0062\/"]"#).unwrap().segments(),
        &[PathSegment::Field("ab/".into())]
    );
    for invalid in [
        r#"$["\uD800"]"#,
        r#"$["\u12"]"#,
        r#"$["\uZZZZ"]"#,
        r#"$."unterminated"#,
    ] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
        assert_eq!(
            try_variant_get(&doc, invalid),
            Err(ErrorCode::InvalidSql),
            "{invalid}"
        );
    }
}

#[test]
fn variant_paths_reject_a_bare_key_after_a_bracket() {
    for invalid in [
        "$['a']b",
        "$[0]a",
        "$[\"a\"]x.y",
        "a[0]b",
        "$['a'",
        "$[",
        "$[]",
        "",
        r#"$."a.b"x"#,
    ] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid:?}");
    }
    let doc = parse_json(r#"{"a":{"b":[10,{"c":"x"}]},"b":"wrong"}"#);
    assert_eq!(try_variant_get(&doc, "$['a']b"), Err(ErrorCode::InvalidSql));
    assert_eq!(variant_get(&doc, "$['a'].b[1].c"), utf8("x"));
    assert_eq!(variant_get(&doc, "a.b[-1]['c']"), utf8("x"));
    assert_eq!(variant_get(&doc, "$.a.b[0]"), utf8("10"));
    assert!(variant_get(&doc, "$.a.b[9223372036854775807]").is_null());
    assert!(variant_get(&doc, "$.a.b[-9223372036854775808]").is_null());
    assert_eq!(
        try_variant_get(&doc, "$.a.b[99999999999999999999]"),
        Err(ErrorCode::InvalidSql)
    );
}

#[test]
fn variant_json_numbers_strings_and_depth() {
    let typed = |text: &str, target: &DataType| {
        reg()
            .eval_try_cast(&parse_json(text), None, target)
            .expect("TRY_CAST")
            .get_scalar(0)
    };
    assert_eq!(
        typed("-9223372036854775808", &DataType::Int64),
        int(i64::MIN)
    );
    assert_eq!(
        typed("18446744073709551615", &DataType::UInt64),
        ScalarValue::UInt64(u64::MAX)
    );
    assert!(typed("18446744073709551615", &DataType::Int64).is_null());
    assert!(typed("-1", &DataType::UInt64).is_null());
    assert!(typed("128", &DataType::Int8).is_null());
    assert_eq!(typed("2.5", &DataType::Int8), ScalarValue::Int8(3));
    assert_eq!(typed("-2.5", &DataType::Int8), ScalarValue::Int8(-3));
    assert_eq!(
        typed("0.1234567890123456789", &DataType::Decimal(38, 10)),
        dec(1_234_567_890, 38, 10)
    );
    for invalid in [
        "1e400",
        "01",
        "1.",
        ".5",
        "-",
        "NaN",
        "Infinity",
        "[1,]",
        "{\"a\":1,}",
        "1 2",
        "\"\\uD800\"",
        "\"\\uDC00\"",
        "\"\\uD800A\"",
        "\"\\x\"",
        "\"a\u{1}\"",
    ] {
        assert!(parse_json(invalid).get_scalar(0).is_null(), "{invalid:?}");
        let strict = reg().eval_scalar(
            ScalarFunc::ParseJson,
            &[&single(&utf8(invalid))],
            None,
            &DataType::Variant,
            1,
        );
        assert!(strict.is_err(), "PARSE_JSON({invalid:?})");
    }
    assert_eq!(typed("\"\\uD83D\\uDE80\"", &DataType::Utf8), utf8("🚀"));
    assert_eq!(typed("\"\\u0000\"", &DataType::Utf8), utf8("\0"));
    // Deep nesting parses iteratively instead of exhausting the stack.
    let depth = 100_000;
    let deep = "[".repeat(depth) + "1" + &"]".repeat(depth);
    assert!(!parse_json(&deep).get_scalar(0).is_null());
    // Non-finite floats serialize as valid JSON.
    let nan = reg()
        .eval_cast(
            &single(&ScalarValue::Float64(f64::NAN)),
            None,
            &DataType::Variant,
        )
        .unwrap();
    assert_eq!(
        call(ScalarFunc::ToJson, &[nan.get_scalar(0)], &DataType::Utf8),
        Some(utf8("null"))
    );
}

// ------------------------------------------------ selection and layout invariants

/// A deterministic xorshift generator, so a failure reproduces exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize].clone()
    }
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    Flat,
    Sliced,
    Dictionary,
    Constant,
}

fn with_layout(rng: &mut Rng, dt: &DataType, rows: &[ScalarValue], layout: Layout) -> Vector {
    match layout {
        Layout::Flat => column(dt, rows),
        Layout::Constant => Vector::new_constant(rows[0].clone(), rows.len()),
        Layout::Sliced => {
            // Pad on both sides so the slice starts at an offset that is not word aligned.
            let pad = 1 + rng.below(70) as usize;
            let mut padded: Vec<ScalarValue> =
                (0..pad).map(|i| rows[i % rows.len()].clone()).collect();
            padded.extend_from_slice(rows);
            padded.extend((0..rng.below(5)).map(|i| rows[i as usize % rows.len()].clone()));
            column(dt, &padded).slice(pad, rows.len())
        }
        Layout::Dictionary => {
            let n = rows.len();
            let mut values: Vec<ScalarValue> = rows.iter().rev().cloned().collect();
            values.push(rows[0].clone());
            Vector::Dictionary(DictionaryVector {
                values: std::sync::Arc::new(column(dt, &values).to_flat()),
                indices: AlignedBuffer::from_slice(
                    &(0..n).map(|r| (n - 1 - r) as u32).collect::<Vec<_>>(),
                ),
                nulls: Some(Bitmap::from_bools(
                    &rows.iter().map(|v| !v.is_null()).collect::<Vec<_>>(),
                )),
            })
        }
    }
}

type Kernel<'a> = &'a dyn Fn(&[&Vector], Option<&SelectivityVector>, usize) -> Eval;
type Generator<'a> = &'a dyn Fn(&mut Rng) -> ScalarValue;
type ScalarCase<'a> = (ScalarFunc, DataType, Vec<(DataType, Generator<'a>)>);

const LAYOUTS: [Layout; 4] = [
    Layout::Flat,
    Layout::Sliced,
    Layout::Dictionary,
    Layout::Constant,
];

/// Builds a selection over `bits` from a bitmap sliced at a non-zero offset.
fn sliced_selection(rng: &mut Rng, bits: &[bool]) -> SelectivityVector {
    let offset = 1 + rng.below(50) as usize;
    let mut padded = vec![true; offset];
    padded.extend_from_slice(bits);
    SelectivityVector::from_bitmap(Bitmap::from_bools(&padded).slice(offset, bits.len()))
}

/// Compares a batch evaluation over mixed layouts and a sparse selection with the
/// same kernel applied to each selected row on its own.
///
/// Each case runs twice over the same inputs. The first selection is random and may
/// select a failing row, so the batch must fail exactly when some selected row fails.
/// The second selection drops every failing row, leaving it in the input as unselected
/// poison, so the batch must succeed and match row by row. Every argument must reach a
/// successful comparison in each of the four layouts.
fn assert_layout_invariant(
    name: &str,
    rng: &mut Rng,
    args: &[(DataType, Generator<'_>)],
    kernel: Kernel<'_>,
) {
    let mut verified = vec![[false; LAYOUTS.len()]; args.len()];
    let mut values_compared = 0usize;
    for case in 0..32 {
        let n = 1 + rng.below(130) as usize;
        // Rotate layouts so each argument meets every layout next to every other.
        let layouts: Vec<Layout> = (0..args.len())
            .map(|k| LAYOUTS[(case + k * (1 + case / 4)) % LAYOUTS.len()])
            .collect();
        let rows: Vec<Vec<ScalarValue>> = args
            .iter()
            .zip(&layouts)
            .map(|((dt, generate), layout)| {
                let mut values: Vec<ScalarValue> = (0..n)
                    .map(|_| {
                        if rng.below(6) == 0 {
                            ScalarValue::Null(dt.clone())
                        } else {
                            generate(rng)
                        }
                    })
                    .collect();
                if matches!(layout, Layout::Constant) {
                    values = vec![values[0].clone(); n];
                }
                values
            })
            .collect();
        let vectors: Vec<Vector> = args
            .iter()
            .zip(&rows)
            .zip(&layouts)
            .map(|(((dt, _), values), layout)| with_layout(rng, dt, values, *layout))
            .collect();
        let refs: Vec<&Vector> = vectors.iter().collect();
        // `None` marks a row whose evaluation fails on its own.
        let alone: Vec<Option<ScalarValue>> = (0..n)
            .map(|r| {
                let one: Vec<Vector> = args
                    .iter()
                    .zip(&rows)
                    .map(|((dt, _), v)| column(dt, &v[r..=r]))
                    .collect();
                let one: Vec<&Vector> = one.iter().collect();
                kernel(&one, None, 1).ok().map(|v| v.get_scalar(0))
            })
            .collect();
        let random: Vec<bool> = (0..n).map(|_| case % 4 == 0 || rng.below(3) != 0).collect();
        let valid: Vec<bool> = random
            .iter()
            .zip(&alone)
            .map(|(&selected, result)| selected && result.is_some())
            .collect();
        for (pass, bits) in [("random", random), ("valid", valid)] {
            // Every fourth case passes no selection at all when every row is selected.
            let active =
                (case % 4 != 0 || bits.contains(&false)).then(|| sliced_selection(rng, &bits));
            let context = || format!("{name} case {case} {pass} selection, layouts {layouts:?}");
            let first_error = (0..n).find(|&r| bits[r] && alone[r].is_none());
            match (kernel(&refs, active.as_ref(), n), first_error) {
                (Err(error), None) => panic!(
                    "{}: batch error {error:?} but every selected row succeeds",
                    context()
                ),
                (Ok(_), Some(r)) => {
                    let args: Vec<_> = rows.iter().map(|v| v[r].clone()).collect();
                    panic!(
                        "{}: row {r} {args:?} fails alone but the batch succeeds",
                        context()
                    );
                }
                (Err(_), Some(_)) => {}
                (Ok(batch), None) => {
                    assert_eq!(batch.len(), n, "{}", context());
                    for (r, expected) in alone.iter().enumerate() {
                        let got = batch.get_scalar(r);
                        match expected {
                            Some(value) if bits[r] => {
                                assert!(
                                    &got == value && got.is_null() == value.is_null(),
                                    "{}: row {r} {:?} gives {got:?}, alone {value:?}",
                                    context(),
                                    rows.iter().map(|v| v[r].clone()).collect::<Vec<_>>()
                                );
                                values_compared += usize::from(!value.is_null());
                            }
                            _ => assert!(
                                got.is_null(),
                                "{}: unselected row {r} gives {got:?}",
                                context()
                            ),
                        }
                    }
                    if bits.contains(&true) {
                        for (seen, layout) in verified.iter_mut().zip(&layouts) {
                            seen[*layout as usize] = true;
                        }
                    }
                }
            }
        }
    }
    assert!(
        verified.iter().all(|seen| seen.iter().all(|&ok| ok)),
        "{name}: a layout never reached a successful batch: {verified:?}"
    );
    assert!(
        values_compared > 0,
        "{name}: no non-NULL result was compared"
    );
}

#[test]
fn kernels_agree_across_layouts_and_skip_unselected_rows() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let small: Generator<'_> = &|r| int(r.below(21) as i64 - 10);
    let extreme: Generator<'_> = &|r| int(r.pick(&[i64::MIN, i64::MAX, -1, 0, 7, -7]));
    let i32s: Generator<'_> = &|r| ScalarValue::Int32(r.below(21) as i32 - 10);
    let dec_small: Generator<'_> = &|r| dec(r.below(2001) as i128 - 1000, 10, 2);
    let dec_max: Generator<'_> = &|r| {
        dec(
            r.pick(&[10i128.pow(38) - 1, 1 - 10i128.pow(38), 0, 3, -50]),
            38,
            0,
        )
    };
    let floats: Generator<'_> = &|r| {
        ScalarValue::Float64(r.pick(&[f64::NAN, -0.0, 0.0, f64::INFINITY, -2.5, 1e300, 0.125]))
    };
    let words: Generator<'_> = &|r| {
        utf8(r.pick(&[
            "",
            "a",
            "🦀",
            "中文",
            "abc",
            "a%b",
            "x🦀y中",
            "  pad ",
            "e\u{301}",
        ]))
    };
    let patterns: Generator<'_> = &|r| {
        utf8(r.pick(&[
            "%", "_", "a%", "%🦀%", "__", "a_c", "%b", "中%", "", "%a%b%", "(",
        ]))
    };
    let numeric_text: Generator<'_> = &|r| {
        utf8(r.pick(&[
            "1",
            "-2.5",
            "x",
            "",
            "1e3",
            "99999999999",
            " 7 ",
            "2024-02-29",
            "2023-02-29",
            "1.5e-3",
            "[1]",
            "2024-01-31",
            "true",
            "0",
            "-0.0001",
            "{\"a\":1}",
        ]))
    };
    let dates: Generator<'_> =
        &|r| ScalarValue::Date32(r.pick(&[-719_162, 2_932_896, 0, -1, 19_782, i32::MAX]));
    let stamps: Generator<'_> = &|r| {
        ts(r.pick(&[
            -1,
            0,
            i64::MIN,
            i64::MAX,
            1_704_067_200_000_001,
            -2_208_988_800_000_000,
        ]))
    };
    let units: Generator<'_> = &|r| {
        utf8(r.pick(&[
            "day",
            "month",
            "year",
            "hour",
            "week",
            "quarter",
            "microsecond",
            "bogus",
        ]))
    };
    let bools: Generator<'_> = &|r| ScalarValue::Boolean(r.below(2) == 0);
    const DOCUMENTS: [&str; 5] = [
        r#"{"a":1,"é":"x","a\nb":[1,2],"k":{"z":null},"":"empty"}"#,
        r#"{"a":"s","é":2.5,"a\nb":[3],"k":{"z":true}}"#,
        r#"[10,{"a":-1}]"#,
        r#"{"k":{"z":[{"a":"deep"}]}}"#,
        "not json",
    ];
    let json_text: Generator<'_> = &|r| utf8(r.pick(&DOCUMENTS));
    let documents: Vec<ScalarValue> = DOCUMENTS[..4]
        .iter()
        .map(|text| parse_json(text).get_scalar(0))
        .collect();
    let json_values: Generator<'_> = &|r| r.pick(&documents);
    let json_paths: Generator<'_> = &|r| {
        utf8(r.pick(&[
            "$.a",
            r#"$["\u00e9"]"#,
            r#"$["a\nb"][1]"#,
            r#"$['a\nb'][0]"#,
            "$.k.z",
            "$.k.z[0].a",
            r#"$[""]"#,
            "$[1].a",
            "$.missing",
            "a",
            "$['a']b",
        ]))
    };

    let i64t = DataType::Int64;
    let d102 = DataType::Decimal(10, 2);
    let d380 = DataType::Decimal(38, 0);
    for (op, out) in [
        (BinaryOp::Add, DataType::Int64),
        (BinaryOp::Mul, DataType::Int64),
        (BinaryOp::Div, DataType::Float64),
        (BinaryOp::IntDiv, DataType::Int64),
        (BinaryOp::Mod, DataType::Int64),
    ] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_binary(op, a[0], a[1], s, &out)
        };
        assert_layout_invariant(
            &format!("BIGINT {op}"),
            &mut rng,
            &[(i64t.clone(), extreme), (i64t.clone(), small)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("INT/BIGINT {op}"),
            &mut rng,
            &[(DataType::Int32, i32s), (i64t.clone(), small)],
            &kernel,
        );
    }
    for (op, out) in [
        (BinaryOp::Add, DataType::Decimal(11, 2)),
        (BinaryOp::Mul, DataType::Decimal(21, 4)),
        (BinaryOp::Div, DataType::Float64),
        (BinaryOp::IntDiv, d380.clone()),
        (BinaryOp::Mod, d102.clone()),
    ] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_binary(op, a[0], a[1], s, &out)
        };
        assert_layout_invariant(
            &format!("DECIMAL {op}"),
            &mut rng,
            &[(d102.clone(), dec_small), (d102.clone(), dec_small)],
            &kernel,
        );
    }
    for op in [
        BinaryOp::Add,
        BinaryOp::Sub,
        BinaryOp::Mul,
        BinaryOp::Mod,
        BinaryOp::IntDiv,
    ] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_binary(op, a[0], a[1], s, &d380)
        };
        assert_layout_invariant(
            &format!("DECIMAL(38) {op}"),
            &mut rng,
            &[(d380.clone(), dec_max), (d380.clone(), dec_max)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("DECIMAL(38)/BIGINT {op}"),
            &mut rng,
            &[(d380.clone(), dec_max), (i64t.clone(), small)],
            &kernel,
        );
    }
    for op in [
        BinaryOp::Eq,
        BinaryOp::Lt,
        BinaryOp::GtEq,
        BinaryOp::IsDistinctFrom,
    ] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_binary(op, a[0], a[1], s, &DataType::Boolean)
        };
        assert_layout_invariant(
            &format!("DOUBLE {op}"),
            &mut rng,
            &[(DataType::Float64, floats), (DataType::Float64, floats)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("BIGINT/DOUBLE {op}"),
            &mut rng,
            &[(i64t.clone(), extreme), (DataType::Float64, floats)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("DECIMAL/BIGINT {op}"),
            &mut rng,
            &[(d102.clone(), dec_small), (i64t.clone(), small)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("VARCHAR {op}"),
            &mut rng,
            &[(DataType::Utf8, words), (DataType::Utf8, words)],
            &kernel,
        );
    }
    for op in [BinaryOp::And, BinaryOp::Or] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_binary(op, a[0], a[1], s, &DataType::Boolean)
        };
        assert_layout_invariant(
            &format!("BOOLEAN {op}"),
            &mut rng,
            &[(DataType::Boolean, bools), (DataType::Boolean, bools)],
            &kernel,
        );
    }

    let text = DataType::Utf8;
    let scalar_cases: Vec<ScalarCase<'_>> = vec![
        (
            ScalarFunc::Substring,
            text.clone(),
            vec![
                (text.clone(), words),
                (i64t.clone(), small),
                (i64t.clone(), extreme),
            ],
        ),
        (
            ScalarFunc::Left,
            text.clone(),
            vec![(text.clone(), words), (i64t.clone(), extreme)],
        ),
        (
            ScalarFunc::Right,
            text.clone(),
            vec![(text.clone(), words), (i64t.clone(), small)],
        ),
        (
            ScalarFunc::Lpad,
            text.clone(),
            vec![
                (text.clone(), words),
                (i64t.clone(), small),
                (text.clone(), words),
            ],
        ),
        (
            ScalarFunc::Repeat,
            text.clone(),
            vec![(text.clone(), words), (i64t.clone(), extreme)],
        ),
        (
            ScalarFunc::SplitPart,
            text.clone(),
            vec![
                (text.clone(), words),
                (text.clone(), words),
                (i64t.clone(), small),
            ],
        ),
        (
            ScalarFunc::Strpos,
            i64t.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (ScalarFunc::Lower, text.clone(), vec![(text.clone(), words)]),
        (
            ScalarFunc::Length,
            i64t.clone(),
            vec![(text.clone(), words)],
        ),
        (
            ScalarFunc::Reverse,
            text.clone(),
            vec![(text.clone(), words)],
        ),
        (
            ScalarFunc::Trim,
            text.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::Replace,
            text.clone(),
            vec![
                (text.clone(), words),
                (text.clone(), words),
                (text.clone(), words),
            ],
        ),
        (
            ScalarFunc::Translate,
            text.clone(),
            vec![
                (text.clone(), words),
                (text.clone(), words),
                (text.clone(), words),
            ],
        ),
        (
            ScalarFunc::Like,
            DataType::Boolean,
            vec![(text.clone(), words), (text.clone(), patterns)],
        ),
        (
            ScalarFunc::RegexpMatches,
            DataType::Boolean,
            vec![(text.clone(), words), (text.clone(), patterns)],
        ),
        (
            ScalarFunc::RegexpReplace,
            text.clone(),
            vec![
                (text.clone(), words),
                (text.clone(), patterns),
                (text.clone(), words),
            ],
        ),
        (
            ScalarFunc::Round,
            d102.clone(),
            vec![(d102.clone(), dec_small), (i64t.clone(), small)],
        ),
        (
            ScalarFunc::Round,
            i64t.clone(),
            vec![(i64t.clone(), extreme), (i64t.clone(), small)],
        ),
        (
            ScalarFunc::Round,
            DataType::Float64,
            vec![(DataType::Float64, floats), (i64t.clone(), extreme)],
        ),
        (
            ScalarFunc::Floor,
            DataType::Decimal(10, 0),
            vec![(d102.clone(), dec_small)],
        ),
        (
            ScalarFunc::Ceil,
            DataType::Decimal(10, 0),
            vec![(d102.clone(), dec_small)],
        ),
        (ScalarFunc::Abs, i64t.clone(), vec![(i64t.clone(), extreme)]),
        (ScalarFunc::Abs, d380.clone(), vec![(d380.clone(), dec_max)]),
        (
            ScalarFunc::Sqrt,
            DataType::Float64,
            vec![(DataType::Float64, floats)],
        ),
        (
            ScalarFunc::Greatest,
            DataType::Float64,
            vec![(DataType::Float64, floats), (DataType::Float64, floats)],
        ),
        (
            ScalarFunc::Coalesce,
            i64t.clone(),
            vec![(i64t.clone(), extreme), (i64t.clone(), small)],
        ),
        (
            ScalarFunc::NullIf,
            i64t.clone(),
            vec![(i64t.clone(), small), (i64t.clone(), small)],
        ),
        (
            ScalarFunc::DateAdd,
            DataType::TimestampMicros,
            vec![
                (text.clone(), units),
                (i64t.clone(), small),
                (DataType::Date32, dates),
            ],
        ),
        (
            ScalarFunc::DateAdd,
            DataType::TimestampMicros,
            vec![
                (text.clone(), units),
                (i64t.clone(), extreme),
                (DataType::TimestampMicros, stamps),
            ],
        ),
        (
            ScalarFunc::DateTrunc,
            DataType::TimestampMicros,
            vec![(text.clone(), units), (DataType::TimestampMicros, stamps)],
        ),
        (
            ScalarFunc::DateDiff,
            i64t.clone(),
            vec![
                (text.clone(), units),
                (DataType::TimestampMicros, stamps),
                (DataType::TimestampMicros, stamps),
            ],
        ),
        (
            ScalarFunc::DatePart,
            i64t.clone(),
            vec![(text.clone(), units), (DataType::TimestampMicros, stamps)],
        ),
        (
            ScalarFunc::ExtractYear,
            DataType::Int32,
            vec![(DataType::Date32, dates)],
        ),
        (
            ScalarFunc::TryParseJson,
            DataType::Variant,
            vec![(text.clone(), numeric_text)],
        ),
        (
            ScalarFunc::ParseJson,
            DataType::Variant,
            vec![(text.clone(), numeric_text)],
        ),
        (
            ScalarFunc::VariantGetStr,
            text.clone(),
            vec![(text.clone(), json_text), (text.clone(), json_paths)],
        ),
        (
            ScalarFunc::VariantGetStr,
            text.clone(),
            vec![(DataType::Variant, json_values), (text.clone(), json_paths)],
        ),
        (
            ScalarFunc::VariantGet,
            DataType::Variant,
            vec![(DataType::Variant, json_values), (text.clone(), json_paths)],
        ),
        (
            ScalarFunc::Concat,
            text.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::ConcatStrict,
            text.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::ConcatWs,
            text.clone(),
            vec![
                (text.clone(), words),
                (text.clone(), words),
                (text.clone(), words),
            ],
        ),
        (
            ScalarFunc::Contains,
            DataType::Boolean,
            vec![(text.clone(), words), (text.clone(), patterns)],
        ),
        (
            ScalarFunc::StringSplit,
            DataType::Variant,
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::MakeArray,
            DataType::Variant,
            vec![
                (text.clone(), words),
                (i64t.clone(), small),
                (DataType::Variant, json_values),
            ],
        ),
        (
            ScalarFunc::JsonExtractScalar,
            text.clone(),
            vec![(text.clone(), json_text), (text.clone(), json_paths)],
        ),
        (
            ScalarFunc::JsonExtractScalar,
            text.clone(),
            vec![(DataType::Variant, json_values), (text.clone(), json_paths)],
        ),
        (
            ScalarFunc::Power,
            DataType::Float64,
            vec![(DataType::Float64, floats), (DataType::Float64, floats)],
        ),
        (
            ScalarFunc::Sign,
            DataType::Int32,
            vec![(DataType::Float64, floats)],
        ),
        (
            ScalarFunc::Least,
            text.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::NullIf,
            text.clone(),
            vec![(text.clone(), words), (text.clone(), words)],
        ),
        (
            ScalarFunc::NullIf,
            DataType::Float64,
            vec![(DataType::Float64, floats), (DataType::Float64, floats)],
        ),
        (
            ScalarFunc::TimeBucket,
            DataType::Date32,
            vec![
                (text.clone(), units),
                (i64t.clone(), small),
                (DataType::Date32, dates),
            ],
        ),
        (
            ScalarFunc::DateBin,
            DataType::TimestampMicros,
            vec![
                (text.clone(), units),
                (i64t.clone(), small),
                (DataType::TimestampMicros, stamps),
                (DataType::Date32, dates),
            ],
        ),
        (
            ScalarFunc::Strftime,
            text.clone(),
            vec![
                (DataType::TimestampMicros, stamps),
                (text.clone(), patterns),
            ],
        ),
    ];
    let mut dictionary_rng = Rng(rng.0);
    for (func, out, args) in &scalar_cases {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, n: usize| {
            reg().eval_scalar(*func, a, s, out, n)
        };
        assert_layout_invariant(&format!("{func}"), &mut rng, args, &kernel);
        assert_dictionary_matches_flat(*func, &mut dictionary_rng, args, &kernel);
    }

    for target in [
        DataType::Int8,
        DataType::Int32,
        DataType::UInt64,
        DataType::Float64,
        DataType::Decimal(10, 4),
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Boolean,
    ] {
        for try_mode in [false, true] {
            let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
                if try_mode {
                    reg().eval_try_cast(a[0], s, &target)
                } else {
                    reg().eval_cast(a[0], s, &target)
                }
            };
            assert_layout_invariant(
                &format!("CAST VARCHAR AS {target}"),
                &mut rng,
                &[(text.clone(), numeric_text)],
                &kernel,
            );
        }
    }
    for target in [
        DataType::Int8,
        DataType::UInt64,
        DataType::Utf8,
        DataType::Decimal(5, 0),
        DataType::Boolean,
        DataType::Variant,
    ] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_cast(a[0], s, &target)
        };
        assert_layout_invariant(
            &format!("CAST DECIMAL AS {target}"),
            &mut rng,
            &[(d102.clone(), dec_small)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("CAST DOUBLE AS {target}"),
            &mut rng,
            &[(DataType::Float64, floats)],
            &kernel,
        );
        assert_layout_invariant(
            &format!("CAST BIGINT AS {target}"),
            &mut rng,
            &[(i64t.clone(), extreme)],
            &kernel,
        );
    }
    for target in [DataType::Utf8, DataType::Date32] {
        let kernel = |a: &[&Vector], s: Option<&SelectivityVector>, _: usize| {
            reg().eval_cast(a[0], s, &target)
        };
        assert_layout_invariant(
            &format!("CAST TIMESTAMP AS {target}"),
            &mut rng,
            &[(DataType::TimestampMicros, stamps)],
            &kernel,
        );
    }
}

#[test]
fn masked_rows_never_raise_division_cast_or_overflow_errors() {
    // Every row outside the selection would fail on its own.
    let active = selection(&[true, false, true, false, false]);
    let lhs = column(
        &DataType::Decimal(10, 2),
        &[
            dec(100, 10, 2),
            dec(1, 10, 2),
            dec(-300, 10, 2),
            dec(5, 10, 2),
            dec(9_999_999_999, 10, 2),
        ],
    );
    let rhs = column(
        &DataType::Decimal(10, 2),
        &[
            dec(200, 10, 2),
            dec(0, 10, 2),
            dec(400, 10, 2),
            dec(0, 10, 2),
            dec(-9_999_999_999, 10, 2),
        ],
    );
    for (op, out) in [
        (BinaryOp::Div, DataType::Float64),
        (BinaryOp::Mod, DataType::Decimal(10, 2)),
        (BinaryOp::IntDiv, DataType::Decimal(38, 0)),
        (BinaryOp::Sub, DataType::Decimal(10, 2)),
    ] {
        let result = reg()
            .eval_binary(op, &lhs, &rhs, Some(&active), &out)
            .unwrap();
        for row in [1, 3, 4] {
            assert!(result.is_null(row), "{op} row {row}");
        }
        assert!(!result.is_null(0) && !result.is_null(2), "{op}");
        // The same rows through a slice whose selection is empty never evaluate.
        let none = SelectivityVector::empty(3);
        let sliced = reg()
            .eval_binary(op, &lhs.slice(1, 3), &rhs.slice(1, 3), Some(&none), &out)
            .unwrap();
        assert!((0..3).all(|r| sliced.is_null(r)), "{op}");
    }
    let zero = Vector::new_constant(int(0), 5);
    let ints = column(
        &DataType::Int64,
        &[int(1), int(i64::MIN), int(2), int(3), int(4)],
    );
    for op in [BinaryOp::Div, BinaryOp::Mod, BinaryOp::IntDiv] {
        let out = if op == BinaryOp::Div {
            DataType::Float64
        } else {
            DataType::Int64
        };
        let empty = reg()
            .eval_binary(op, &ints, &zero, Some(&SelectivityVector::empty(5)), &out)
            .unwrap();
        assert!((0..5).all(|r| empty.is_null(r)), "{op}");
    }
    let texts = column(
        &DataType::Utf8,
        &[
            utf8("1.5"),
            utf8("oops"),
            utf8("2"),
            utf8("2023-02-29"),
            utf8(""),
        ],
    );
    for (target, valid, expected) in [
        (DataType::Decimal(5, 2), "2", dec(200, 5, 2)),
        (DataType::Float64, "2", ScalarValue::Float64(2.0)),
        (DataType::Int32, "2", ScalarValue::Int32(2)),
        (DataType::Date32, "2024-02-29", date(2024, 2, 29)),
        (DataType::Boolean, "true", ScalarValue::Boolean(true)),
        (
            DataType::Variant,
            "2",
            utf8("2").cast_to(&DataType::Variant).unwrap(),
        ),
    ] {
        let rows = selection(&[false, false, false, false, false]);
        let result = reg().eval_cast(&texts, Some(&rows), &target).unwrap();
        assert!((0..5).all(|r| result.is_null(r)), "{target}");
        // One valid row among rows that cannot be cast to any of these targets
        // except VARIANT.
        let mixed = column(
            &DataType::Utf8,
            &[
                utf8("1.5x"),
                utf8("oops"),
                utf8(valid),
                utf8("2023-02-29"),
                utf8(""),
            ],
        );
        let result = reg()
            .eval_cast(
                &mixed,
                Some(&selection(&[false, false, true, false, false])),
                &target,
            )
            .expect("only the valid row is selected");
        assert_eq!(result.get_scalar(2), expected, "{target}");
        assert!([0, 1, 3, 4].iter().all(|&r| result.is_null(r)), "{target}");
        // The same through a slice that starts at the valid row.
        let sliced = reg()
            .eval_cast(
                &mixed.slice(2, 3),
                Some(&selection(&[true, false, false])),
                &target,
            )
            .expect("only the valid row is selected");
        assert_eq!(sliced.get_scalar(0), expected, "{target}");
        assert!(sliced.is_null(1) && sliced.is_null(2), "{target}");
    }
    let units = Vector::new_constant(utf8("month"), 3);
    let counts = column(&DataType::Int64, &[int(1), int(i64::MAX), int(i64::MIN)]);
    let dates = column(
        &DataType::Date32,
        &[date(2024, 1, 31), date(2024, 1, 31), date(1, 1, 1)],
    );
    let added = reg()
        .eval_scalar(
            ScalarFunc::DateAdd,
            &[&units, &counts, &dates],
            Some(&selection(&[true, false, false])),
            &DataType::Date32,
            3,
        )
        .unwrap();
    assert_eq!(added.get_scalar(0), date(2024, 2, 29));
    assert!(added.is_null(1) && added.is_null(2));
}

#[test]
fn extrema_and_nullif_keep_nulls_nan_and_zero_ties() {
    let f = ScalarValue::Float64;
    let null = ScalarValue::Null(DataType::Float64);
    let a = column(
        &DataType::Float64,
        &[f(-0.), f(f64::NAN), f(2.), null.clone(), f(4.), f(5.)],
    );
    let b = column(
        &DataType::Float64,
        &[
            f(0.),
            f(f64::NAN),
            null.clone(),
            null.clone(),
            f(f64::NAN),
            f(7.),
        ],
    );
    let mask = selection(&[true, true, true, true, true, false]);
    let run = |func| {
        reg()
            .eval_scalar(func, &[&a, &b], Some(&mask), &DataType::Float64, 6)
            .unwrap()
    };
    let greatest = run(ScalarFunc::Greatest);
    let least = run(ScalarFunc::Least);
    let nullif = run(ScalarFunc::NullIf);
    assert!(
        matches!(greatest.get_scalar(0), ScalarValue::Float64(v) if v.to_bits() == 0.0_f64.to_bits())
    );
    assert!(
        matches!(least.get_scalar(0), ScalarValue::Float64(v) if v.to_bits() == (-0.0_f64).to_bits())
    );
    assert!(nullif.is_null(0) && nullif.is_null(1));
    for v in [&greatest, &least, &nullif] {
        assert_eq!(v.get_scalar(2), f(2.));
        assert!(v.is_null(3) && v.is_null(5));
    }
    assert_eq!(greatest.get_scalar(4), f(f64::NAN));
    assert_eq!(least.get_scalar(4), f(4.));
    assert_eq!(nullif.get_scalar(4), f(4.));
}

#[test]
fn bucket_grid_is_lazy_and_distinguishes_each_origin() {
    let unit = Vector::new_constant(utf8("month"), 4);
    let counts = Vector::new_constant(int(1), 4);
    let null = ScalarValue::Null(DataType::Date32);
    let dt = DataType::Date32;
    let values = column(
        &dt,
        &[
            null.clone(),
            date(2024, 2, 28),
            date(2024, 2, 29),
            date(2024, 2, 28),
        ],
    );
    let origins = column(
        &dt,
        &[
            null.clone(),
            date(2024, 1, 31),
            date(2024, 1, 31),
            date(2024, 1, 15),
        ],
    );
    let run = |n, origin, mask| {
        reg().eval_scalar(
            ScalarFunc::TimeBucket,
            &[&unit, n, &values, origin],
            mask,
            &dt,
            4,
        )
    };
    let out = run(&counts, &origins, None).unwrap();
    assert!(out.is_null(0));
    assert_eq!(out.get_scalar(1), date(2024, 1, 31));
    assert_eq!(out.get_scalar(2), date(2024, 2, 29));
    assert_eq!(out.get_scalar(3), date(2024, 2, 15));
    let fixed = Vector::new_constant(date(2024, 1, 31), 4);
    let out = run(&counts, &fixed, None).unwrap();
    assert_eq!(out.get_scalar(3), date(2024, 1, 31));
    let zero = Vector::new_constant(int(0), 4);
    let null_only = selection(&[true, false, false, false]);
    assert!(run(&zero, &fixed, Some(&null_only)).unwrap().is_null(0));
    assert!(run(&zero, &fixed, None).is_err());
}

#[test]
fn dictionary_results_share_codes_and_keep_outer_nulls_and_selection() {
    let values = column(
        &DataType::Utf8,
        &[
            utf8("ab:字"),
            utf8("cd:é"),
            ScalarValue::Null(DataType::Utf8),
        ],
    );
    let codes = AlignedBuffer::from_slice(&[0, 1, 0, 2, 1, 1, 0, 2, 0]);
    let input = Vector::Dictionary(DictionaryVector {
        indices: codes.clone(),
        values: values.to_flat().into(),
        nulls: Some(Bitmap::from_bools(&[
            true, true, false, true, true, false, true, true, true,
        ])),
    });
    let active = selection(&[true, false, true, true, true, true, true, true, false]);
    let sep = Vector::new_constant(utf8(":"), input.len());
    let idx = Vector::new_constant(int(-1), input.len());
    let result = reg()
        .eval_scalar(
            ScalarFunc::SplitPart,
            &[&input, &sep, &idx],
            Some(&active),
            &DataType::Utf8,
            input.len(),
        )
        .unwrap();
    let Vector::Dictionary(dict) = &result else {
        panic!("expected code reuse")
    };
    assert_eq!(dict.indices.as_ptr(), codes.as_ptr());
    assert_eq!(dict.values.len(), 3);
    let upper = reg()
        .eval_scalar(
            ScalarFunc::Upper,
            &[&result],
            None,
            &DataType::Utf8,
            input.len(),
        )
        .unwrap();
    for row in 0..input.len() {
        let expected = match row {
            0 | 6 => utf8("字"),
            4 => utf8("É"),
            _ => ScalarValue::Null(DataType::Utf8),
        };
        assert_eq!(upper.get_scalar(row), expected, "row {row}");
    }
}

#[test]
fn dictionary_errors_follow_active_row_order_and_ignore_unused_values() {
    let values = column(&DataType::Utf8, &[utf8("f"), utf8("zz"), utf8("F0")]);
    let input = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[1, 0, 2, 2, 2, 2, 2, 2, 2]),
        values: values.to_flat().into(),
        nulls: None,
    });
    let decode = |mask| {
        reg().eval_scalar(
            ScalarFunc::Unhex,
            &[&input],
            mask,
            &DataType::Binary,
            input.len(),
        )
    };
    assert!(
        decode(None)
            .unwrap_err()
            .message
            .contains("Invalid hex digit")
    );
    let skip_first = selection(&[false, true, true, true, true, true, true, true, true]);
    assert!(
        decode(Some(&skip_first))
            .unwrap_err()
            .message
            .contains("even number")
    );
    let valid = selection(&[false, false, true, true, true, true, true, true, true]);
    let result = decode(Some(&valid)).unwrap();
    assert!(result.is_null(0) && result.is_null(1));
    assert_eq!(result.get_scalar(2), ScalarValue::Binary(vec![0xf0]));
    assert!(matches!(result, Vector::Dictionary(_)));
}

/// Run each scalar case with a repeated first input and broadcast parameters.
/// The ordinary layout sweep uses a permutation, so its dictionary has no reuse.
fn assert_dictionary_matches_flat(
    func: ScalarFunc,
    rng: &mut Rng,
    args: &[(DataType, Generator<'_>)],
    kernel: Kernel<'_>,
) {
    let Some(((dt, generate), rest)) = args.split_first() else {
        return;
    };
    let n = 131;
    for _ in 0..8 {
        let mut entries: Vec<_> = (0..15).map(|_| generate(rng)).collect();
        entries.push(ScalarValue::Null(dt.clone()));
        let dictionary = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(
                &(0..n).map(|_| rng.below(16) as u32).collect::<Vec<_>>(),
            ),
            nulls: Some(Bitmap::from_bools(
                &(0..n).map(|_| rng.below(5) != 0).collect::<Vec<_>>(),
            )),
            values: column(dt, &entries).to_flat().into(),
        });
        let flat = Vector::Flat(dictionary.to_flat());
        let constants: Vec<_> = rest
            .iter()
            .map(|(_, gen_value)| Vector::new_constant(gen_value(rng), n))
            .collect();
        let mask = sliced_selection(rng, &(0..n).map(|i| i % 3 != 1).collect::<Vec<_>>());
        let evaluate = |input: &Vector| {
            let inputs: Vec<_> = std::iter::once(input).chain(&constants).collect();
            kernel(&inputs, Some(&mask), n)
        };
        match (evaluate(&dictionary), evaluate(&flat)) {
            (Ok(actual), Ok(expected)) => {
                assert_eq!(actual.data_type(), expected.data_type());
                for i in 0..n {
                    assert_eq!(
                        actual.get_scalar(i),
                        expected.get_scalar(i),
                        "{func} row {i}"
                    );
                }
            }
            (Err(actual), Err(expected)) => {
                assert_eq!(actual.code, expected.code, "{func}");
                assert_eq!(actual.message, expected.message, "{func}");
            }
            (actual, expected) => panic!("{func} dictionary {actual:?}, flat {expected:?}"),
        }
    }
}

#[test]
fn dictionary_kernels_propagate_nulls_for_each_result_type() {
    use DataType::Binary;
    use DataType::Int32;
    use DataType::Int64;
    use DataType::TimestampMicros;
    use DataType::Utf8;
    use DataType::Variant;
    use ScalarFunc::*;

    let check = |func, out, value: &ScalarValue, params: &[ScalarValue]| {
        let dt = value.data_type();
        let entries = column(&dt, &[value.clone(), ScalarValue::Null(dt.clone())]);
        let input = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0, 0, 1, 0, 1, 0]),
            values: entries.to_flat().into(),
            nulls: Some(Bitmap::from_bools(&[true, false, true, true, true, true])),
        });
        let constants: Vec<_> = params
            .iter()
            .map(|v| Vector::new_constant(v.clone(), input.len()))
            .collect();
        let run = |first: &Vector| {
            let args: Vec<_> = std::iter::once(first).chain(&constants).collect();
            reg()
                .eval_scalar(func, &args, None, &out, input.len())
                .unwrap()
        };
        let actual = run(&input);
        let expected = run(&Vector::Flat(input.to_flat()));
        if matches!(func, Length | OctetLength) {
            assert!(matches!(actual, Vector::Flat(_)), "{func}");
        } else {
            assert!(matches!(actual, Vector::Dictionary(_)), "{func}");
        }
        assert_eq!(actual.data_type(), out, "{func}");
        assert!(
            !actual.is_null(0) && actual.is_null(1) && actual.is_null(2),
            "{func}"
        );
        for row in 0..input.len() {
            assert_eq!(
                actual.get_scalar(row),
                expected.get_scalar(row),
                "{func} row {row}"
            );
        }
    };
    let text = utf8(" é:字 ");
    for func in [Upper, Lower, Trim, Ltrim, Rtrim, Reverse, Hex] {
        check(func, Utf8, &text, &[]);
    }
    for func in [Length, OctetLength] {
        check(func, Int32, &text, &[]);
    }
    check(Unhex, Binary, &utf8("ab00"), &[]);
    for func in [Left, Right, Substring, Repeat] {
        check(func, Utf8, &text, &[int(2)]);
    }
    for func in [Lpad, Rpad] {
        check(func, Utf8, &text, &[int(7), utf8("x")]);
    }
    check(ConcatStrict, Utf8, &text, &[utf8("x")]);
    check(Replace, Utf8, &text, &[utf8(":"), utf8("x")]);
    check(SplitPart, Utf8, &text, &[utf8(":"), int(2)]);
    check(Strpos, Int64, &text, &[utf8(":")]);
    check(StringSplit, Variant, &text, &[utf8(":")]);
    let json = r#"{"k":1}"#;
    let object = parse_json(json).get_scalar(0);
    let array = parse_json("[1,2]").get_scalar(0);
    for func in [ParseJson, TryParseJson] {
        check(func, Variant, &utf8(json), &[]);
    }
    check(ToJson, Utf8, &object, &[]);
    check(VariantTypeof, Utf8, &object, &[]);
    check(ObjectKeys, Variant, &object, &[]);
    check(ArrayLength, Int64, &array, &[]);
    check(ArrayElement, Variant, &array, &[int(1)]);
    check(ArraySlice, Variant, &array, &[int(1), int(2)]);
    check(VariantGetField, Variant, &object, &[utf8("k")]);
    check(VariantGetFieldStr, Utf8, &object, &[utf8("k")]);
    for func in [VariantGet, JsonExtract] {
        check(func, Variant, &object, &[utf8("$.k")]);
    }
    for func in [VariantGetStr, JsonExtractString, JsonExtractScalar] {
        check(func, Utf8, &object, &[utf8("$.k")]);
    }
    check(Strftime, Utf8, &ts(0), &[utf8("%Y")]);
    for func in [Strptime, TryStrptime, DateParse] {
        check(
            func,
            TimestampMicros,
            &utf8("2024-02-29"),
            &[utf8("%Y-%m-%d")],
        );
    }
}
