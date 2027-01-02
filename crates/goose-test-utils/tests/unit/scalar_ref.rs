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

//! Checks each reference function against the function registry on constant and column inputs.

use std::cmp::Ordering;

use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::scalar_fn;
use goose_test_utils::test_utils::civil;
use goose_test_utils::test_utils::compare;
use goose_test_utils::test_utils::days_from_civil;
use goose_test_utils::test_utils::reference_cast;
use goose_test_utils::test_utils::scalar_kernel_function;
use goose_vector::Vector;

type Outcome = Result<ScalarValue, ErrorCode>;

fn s(text: &str) -> ScalarValue {
    ScalarValue::Utf8(text.to_owned())
}

fn i(value: i64) -> ScalarValue {
    ScalarValue::Int64(value)
}

fn f(value: f64) -> ScalarValue {
    ScalarValue::Float64(value)
}

fn null(data_type: DataType) -> ScalarValue {
    ScalarValue::Null(data_type)
}

/// Floats must match bit for bit, except that any NaN matches any NaN. A typed NULL matches
/// only the same type unless `loose_nulls` is set.
fn same(a: &Outcome, b: &Outcome, loose_nulls: bool) -> bool {
    match (a, b) {
        (Ok(ScalarValue::Float32(x)), Ok(ScalarValue::Float32(y))) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        (Ok(ScalarValue::Float64(x)), Ok(ScalarValue::Float64(y))) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        (Ok(ScalarValue::Null(_)), Ok(ScalarValue::Null(_))) if loose_nulls => true,
        (Ok(x), Ok(y)) => x.data_type() == y.data_type() && x == y,
        (Err(x), Err(y)) => x == y,
        _ => false,
    }
}

/// Two-row column holding `value` twice, so kernels take their non-constant path.
fn column(value: &ScalarValue) -> Vector {
    Vector::from_scalars(&value.data_type(), &[value.clone(), value.clone()]).unwrap()
}

/// Evaluates `func` with the binder's result type for literal arguments.
fn check(func: ScalarFunc, args: &[ScalarValue]) {
    let target = scalar_fn(func, args.iter().cloned().map(Expr::Literal).collect()).get_type();
    check_as(func, args, &target);
}

fn check_as(func: ScalarFunc, args: &[ScalarValue], target: &DataType) {
    let reference: Outcome = scalar_kernel_function(func, args, target)
        .map(|value| value.unwrap_or_else(|| panic!("{func}{args:?} -> {target} has no reference")))
        .map_err(|error| error.code);
    let registry = FuncRegistry::get();
    let constant = registry
        .eval_scalar_func(func, args, target)
        .map_err(|error| error.code);
    assert!(
        same(&reference, &constant, false),
        "{func}{args:?} -> {target}: reference {reference:?}, constant kernel {constant:?}"
    );
    if args.is_empty() || args.iter().any(|arg| arg.data_type() == DataType::Null) {
        return;
    }
    let columns: Vec<Vector> = args.iter().map(column).collect();
    let columns: Vec<&Vector> = columns.iter().collect();
    let flat = registry
        .eval_scalar(func, &columns, None, target, 2)
        .map(|vector| vector.get_scalar(0))
        .map_err(|error| error.code);
    assert!(
        same(&reference, &flat, true),
        "{func}{args:?} -> {target}: reference {reference:?}, column kernel {flat:?}"
    );
}

fn check_cast(value: &ScalarValue, target: &DataType) {
    let reference: Outcome = reference_cast(value, target)
        .unwrap_or_else(|| panic!("CAST({value:?} AS {target}) has no reference"))
        .map_err(|error| error.code);
    let scalar = value.cast_to(target).map_err(|error| error.code());
    let registry = FuncRegistry::get();
    let constant = registry
        .eval_cast(&Vector::new_constant(value.clone(), 1), None, target)
        .map(|vector| vector.get_scalar(0))
        .map_err(|error| error.code);
    let flat = registry
        .eval_cast(&column(value), None, target)
        .map(|vector| vector.get_scalar(0))
        .map_err(|error| error.code);
    for (path, actual, loose) in [
        ("scalar cast", &scalar, false),
        ("constant kernel", &constant, false),
        ("column kernel", &flat, true),
    ] {
        assert!(
            same(&reference, actual, loose),
            "CAST({value:?} AS {target}): reference {reference:?}, {path} {actual:?}"
        );
    }
}

fn integers() -> Vec<ScalarValue> {
    use ScalarValue::*;
    vec![
        Int8(i8::MIN),
        Int8(-1),
        Int8(i8::MAX),
        Int16(i16::MIN),
        Int16(7),
        Int16(i16::MAX),
        Int32(i32::MIN),
        Int32(-5),
        Int32(0),
        Int32(i32::MAX),
        Int64(i64::MIN),
        Int64(i64::MIN + 1),
        Int64(-42),
        Int64(i64::MAX),
        UInt8(0),
        UInt8(u8::MAX),
        UInt16(u16::MAX),
        UInt32(u32::MAX),
        UInt64(0),
        UInt64(u64::MAX),
    ]
}

fn doubles() -> Vec<f64> {
    vec![
        0.0,
        -0.0,
        0.5,
        -0.5,
        1.5,
        -1.5,
        2.5,
        -2.7,
        0.49999999999999994,
        4_503_599_627_370_497.0,
        1e300,
        -1e-300,
        f64::MIN_POSITIVE,
        f64::MAX,
        f64::MIN,
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ]
}

fn decimals() -> Vec<ScalarValue> {
    let max = 10i128.pow(38) - 1;
    vec![
        ScalarValue::Decimal128(12_345, 10, 2),
        ScalarValue::Decimal128(-12_345, 10, 2),
        ScalarValue::Decimal128(-1, 10, 2),
        ScalarValue::Decimal128(0, 10, 2),
        ScalarValue::Decimal128(12_345, 5, 5),
        ScalarValue::Decimal128(-99_999, 5, 0),
        ScalarValue::Decimal128(max, 38, 0),
        ScalarValue::Decimal128(-max, 38, 38),
        ScalarValue::Decimal128(max, 38, 1),
    ]
}

fn numbers() -> Vec<ScalarValue> {
    let mut values = integers();
    values.extend(doubles().into_iter().map(f));
    values.extend(
        doubles()
            .into_iter()
            .map(|x| ScalarValue::Float32(x as f32)),
    );
    values.extend(decimals());
    values
}

#[test]
fn numeric_rounding_and_sign_match_the_registry() {
    use ScalarFunc::*;
    let mut values = numbers();
    values.extend([
        null(DataType::Int32),
        null(DataType::Float64),
        null(DataType::Decimal(10, 2)),
        null(DataType::Null),
    ]);
    for value in &values {
        for func in [Abs, Ceil, Floor, Trunc, Sign] {
            check(func, std::slice::from_ref(value));
        }
    }
}

#[test]
fn float_math_matches_the_registry_including_domain_errors() {
    use ScalarFunc::*;
    let mut inputs: Vec<ScalarValue> = doubles().into_iter().map(f).collect();
    inputs.extend([
        f(-1.0),
        f(1.0),
        f(2.0),
        f(100.0),
        f(709.8),
        null(DataType::Float64),
    ]);
    for value in &inputs {
        for func in [Sqrt, Exp, Ln, Log10, Log2] {
            check(func, std::slice::from_ref(value));
        }
    }
    let bases = [
        -8.0,
        -2.5,
        -1.0,
        -0.0,
        0.0,
        0.5,
        2.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let exponents = [
        -1.0,
        0.0,
        0.5,
        1.0 / 3.0,
        2.0,
        3.0,
        -0.5,
        1e308,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    for base in bases {
        for exponent in exponents {
            check(Power, &[f(base), f(exponent)]);
        }
        check(Power, &[f(base), null(DataType::Float64)]);
    }
}

#[test]
fn comparison_functions_match_the_registry() {
    use ScalarFunc::*;
    let date = ScalarValue::Date32;
    let lists: Vec<Vec<ScalarValue>> = vec![
        vec![i(1), i(3), i(2)],
        vec![i(i64::MIN), i(i64::MAX)],
        vec![null(DataType::Int64), i(2), null(DataType::Int64)],
        vec![null(DataType::Int64), null(DataType::Int64)],
        vec![ScalarValue::Int8(-1), ScalarValue::Int8(i8::MIN)],
        vec![ScalarValue::UInt64(u64::MAX), ScalarValue::UInt64(0)],
        vec![f(f64::NAN), f(1.0), f(f64::INFINITY)],
        vec![f(f64::NEG_INFINITY), f(-0.0)],
        vec![f(0.0), f(-0.0)],
        vec![f(-0.0), f(0.0)],
        vec![ScalarValue::Float32(f32::NAN), ScalarValue::Float32(-1.0)],
        vec![s("b"), s("aa"), s("é"), s("e")],
        vec![s(""), null(DataType::Utf8), s("🦆")],
        vec![date(-1), date(0), date(i32::MIN)],
        vec![
            ScalarValue::TimestampMicros(i64::MIN),
            ScalarValue::TimestampMicros(5),
        ],
        vec![ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
        vec![
            ScalarValue::Decimal128(150, 10, 2),
            ScalarValue::Decimal128(-3, 10, 2),
        ],
        vec![s("only")],
    ];
    for list in &lists {
        check(Greatest, list);
        check(Least, list);
    }
    let pairs = [
        (i(1), i(1)),
        (i(1), i(2)),
        (null(DataType::Int64), i(1)),
        (i(1), null(DataType::Int64)),
        (ScalarValue::Int8(i8::MIN), ScalarValue::Int8(i8::MIN)),
        (f(f64::NAN), f(f64::NAN)),
        (f(0.0), f(-0.0)),
        (f(-0.0), f(0.0)),
        (f(f64::INFINITY), f(f64::MAX)),
        (ScalarValue::Float32(-0.0), ScalarValue::Float32(0.0)),
        (s("a"), s("a")),
        (s("é"), s("e\u{301}")),
        (s(""), s("")),
        (date(11_016), date(11_016)),
        (ScalarValue::Boolean(false), ScalarValue::Boolean(true)),
        (
            ScalarValue::Decimal128(100, 10, 2),
            ScalarValue::Decimal128(100, 10, 2),
        ),
    ];
    for (a, b) in pairs {
        check(NullIf, &[a, b]);
    }
}

#[test]
fn scale_zero_decimals_beyond_the_integer_range_compare_with_floats() {
    let big = 10i128.pow(20);
    for (decimal, float, expected) in [
        (big, 1e20, Ordering::Equal),
        (big, 1e19, Ordering::Greater),
        (-big, -1e19, Ordering::Less),
        (1 << 64, 2f64.powi(64), Ordering::Equal),
        (10i128.pow(38) - 1, f64::INFINITY, Ordering::Less),
        (big, f64::NAN, Ordering::Less),
    ] {
        let decimal = ScalarValue::Decimal128(decimal, 38, 0);
        assert_eq!(
            compare(&decimal, &f(float)),
            Some(expected),
            "{decimal:?} vs {float}"
        );
        assert_eq!(compare(&f(float), &decimal), Some(expected.reverse()));
        check(ScalarFunc::NullIf, &[decimal, f(float)]);
    }
}

const TEXTS: [&str; 11] = [
    "",
    "a",
    "héllo",
    "日本語",
    "🦆goose🦆",
    " \t padded \n ",
    "\u{3000}wide\u{2003}",
    "aaa",
    "a,b,,c",
    "e\u{301}x",
    "xxhéxx",
];

#[test]
fn trimming_reversal_and_search_match_the_registry() {
    use ScalarFunc::*;
    for text in TEXTS {
        for func in [Trim, Ltrim, Rtrim, Reverse] {
            check(func, &[s(text)]);
        }
        for set in ["", "a", "x", "🦆", "é ", "xyz"] {
            for func in [Trim, Ltrim, Rtrim] {
                check(func, &[s(text), s(set)]);
            }
        }
        for needle in ["", "l", "語", "🦆", "zz", ",", "é", text] {
            check(Strpos, &[s(text), s(needle)]);
            for func in [StartsWith, EndsWith, Contains] {
                check(func, &[s(text), s(needle)]);
            }
        }
        for func in [Upper, Lower, Length, OctetLength] {
            check(func, &[s(text)]);
        }
    }
    for func in [Trim, Reverse, Upper, Length] {
        check(func, &[null(DataType::Utf8)]);
    }
    check(Trim, &[s("xx"), null(DataType::Utf8)]);
    check(Strpos, &[null(DataType::Utf8), s("x")]);
}

#[test]
fn positional_string_functions_match_the_registry() {
    use ScalarFunc::*;
    let positions = [i64::MIN, -100, -5, -2, -1, 0, 1, 2, 4, 100, i64::MAX];
    let lengths = [i64::MIN, -2, 0, 1, 3, i64::MAX];
    for text in TEXTS {
        for start in positions {
            check(Substring, &[s(text), i(start)]);
            for len in lengths {
                check(Substring, &[s(text), i(start), i(len)]);
            }
            check(Left, &[s(text), i(start)]);
            check(Right, &[s(text), i(start)]);
        }
        for delimiter in ["", ",", "a", "aa", "🦆", "x"] {
            for index in [i64::MIN, -3, -2, -1, 0, 1, 2, 4, i64::MAX] {
                check(SplitPart, &[s(text), s(delimiter), i(index)]);
            }
        }
    }
    check(Substring, &[s("abc"), null(DataType::Int64)]);
    check(Substring, &[s("abc"), i(1), null(DataType::Int64)]);
    check(Left, &[null(DataType::Utf8), i(1)]);
    check(SplitPart, &[s("a,b"), s(","), null(DataType::Int64)]);
}

#[test]
fn growing_string_functions_match_the_registry() {
    use ScalarFunc::*;
    for text in TEXTS {
        for from in ["", "a", "aa", "x", "🦆", "é", "aé🦆"] {
            for to in ["", "XY", "🦢", "X"] {
                check(Replace, &[s(text), s(from), s(to)]);
                check(Translate, &[s(text), s(from), s(to)]);
            }
        }
        for count in [i64::MIN, -1, 0, 1, 3, 9_000_000, i64::MAX] {
            check(Repeat, &[s(text), i(count)]);
        }
        for width in [i64::MIN, -1, 0, 2, 5, 12, 20_000_000, i64::MAX] {
            for func in [Lpad, Rpad] {
                check(func, &[s(text), i(width)]);
                for fill in ["", "*", "🦆é", "xyz"] {
                    check(func, &[s(text), i(width), s(fill)]);
                }
            }
        }
    }
    check(Repeat, &[null(DataType::Utf8), i(2)]);
    check(Lpad, &[s("a"), i(3), null(DataType::Utf8)]);
    check(Replace, &[s("a"), null(DataType::Utf8), s("b")]);
    check(Translate, &[null(DataType::Utf8), s("a"), s("b")]);
    check(Translate, &[s("a"), null(DataType::Utf8), s("b")]);
    check(Translate, &[s("a"), s("a"), null(DataType::Utf8)]);
}

#[test]
fn concatenation_matches_the_registry() {
    use ScalarFunc::*;
    let nul = || null(DataType::Utf8);
    let lists: Vec<Vec<ScalarValue>> = vec![
        vec![],
        vec![nul()],
        vec![s("a"), nul(), s("日本")],
        vec![s(""), s("")],
        vec![s("🦆"), s("é")],
        vec![nul(), nul()],
    ];
    for list in &lists {
        check(Concat, list);
    }
    for (a, b) in [
        (s("a"), s("b")),
        (s(""), s("🦆")),
        (s("a"), nul()),
        (nul(), s("b")),
        (nul(), nul()),
    ] {
        check(ConcatStrict, &[a, b]);
    }
    let ws: Vec<Vec<ScalarValue>> = vec![
        vec![s(",")],
        vec![s(", "), s("a"), nul(), s("b")],
        vec![nul(), s("a"), s("b")],
        vec![s(""), s("x"), s("y")],
        vec![s("🦆"), nul()],
        vec![s("-"), s(""), s("")],
    ];
    for list in &ws {
        check(ConcatWs, list);
    }
}

/// Days since 1970-01-01, including the extremes of the 32-bit range, leap days, century
/// years and dates before the epoch.
const DAYS: [i32; 20] = [
    i32::MIN,
    i32::MIN + 1,
    -719_528, // 0000-01-01
    -719_469, // 0000-02-29
    -719_162, // 0001-01-01
    -141_428, // 1582-10-15
    -25_567,  // 1900-01-01
    -25_508,  // 1900-03-01
    -366,
    -1,
    0,
    59, // 1970-03-01
    10_956,
    11_016, // 2000-02-29
    11_017,
    19_782,    // 2024-02-29
    19_723,    // 2024-01-01
    20_088,    // 2024-12-31
    2_932_896, // 9999-12-31
    i32::MAX,
];

const MICROS: [i64; 12] = [
    i64::MIN,
    i64::MIN + 1,
    -62_135_596_800_000_000, // 0001-01-01
    -86_400_000_001,
    -1,
    0,
    1,
    86_399_999_999,
    951_782_400_000_000 + 45_296_789_012, // 2000-02-29 12:34:56.789012
    1_704_067_199_999_999,                // 2023-12-31 23:59:59.999999
    1_700_000_000_123_456,
    i64::MAX,
];

fn temporal_values() -> Vec<ScalarValue> {
    let mut values: Vec<ScalarValue> = DAYS.into_iter().map(ScalarValue::Date32).collect();
    values.extend(MICROS.into_iter().map(ScalarValue::TimestampMicros));
    values
}

const UNITS: [&str; 14] = [
    "microsecond",
    "millisecond",
    "second",
    "minute",
    "hour",
    "day",
    "week",
    "month",
    "quarter",
    "year",
    "DAYS",
    " Weeks ",
    "Months",
    "years",
];

#[test]
fn calendar_conversion_matches_known_dates_and_round_trips() {
    for (days, date) in [
        (0, (1970, 1, 1)),
        (-1, (1969, 12, 31)),
        (11_016, (2000, 2, 29)),
        (-719_162, (1, 1, 1)),
        (-719_528, (0, 1, 1)),
        (-25_508, (1900, 3, 1)),
        (2_932_896, (9999, 12, 31)),
    ] {
        assert_eq!(civil(days), date, "{days}");
        assert_eq!(days_from_civil(date.0, date.1, date.2), days, "{date:?}");
    }
    for days in (-1_000_000..1_000_000).step_by(997).chain(-1_500..1_500) {
        let (year, month, day) = civil(days);
        assert_eq!(days_from_civil(year, month, day), days);
        let (next_year, next_month, next_day) = civil(days + 1);
        if next_day != 1 {
            assert_eq!((next_year, next_month, next_day), (year, month, day + 1));
        } else if next_month != 1 {
            assert_eq!((next_year, next_month), (year, month + 1));
        } else {
            assert_eq!((next_year, month, day), (year + 1, 12, 31));
        }
    }
}

#[test]
fn date_extraction_matches_the_registry() {
    use ScalarFunc::*;
    let days = DAYS
        .into_iter()
        .chain((-1_000_000..1_000_000).step_by(7_919))
        .chain(-800..800);
    for day in days {
        for func in [ExtractYear, ExtractMonth, ExtractDay] {
            check(func, &[ScalarValue::Date32(day)]);
        }
    }
    check(ExtractYear, &[null(DataType::Date32)]);
    let mut parts = UNITS.to_vec();
    parts.extend(["isodow", "dow", "DayOfWeek", "doy", " dayofyear "]);
    for value in temporal_values() {
        for part in &parts {
            check(DatePart, &[s(part), value.clone()]);
        }
    }
    for day in -800..800 {
        check(DatePart, &[s("week"), ScalarValue::Date32(day)]);
        check(DatePart, &[s("dow"), ScalarValue::Date32(day)]);
    }
    check(DatePart, &[s("year"), null(DataType::Date32)]);
}

#[test]
fn date_arithmetic_matches_the_registry() {
    use ScalarFunc::*;
    let values = temporal_values();
    let counts = [i64::MIN, -1_000_000, -25, -1, 0, 1, 13, 1_000_000, i64::MAX];
    for unit in UNITS {
        for value in &values {
            check(DateTrunc, &[s(unit), value.clone()]);
            check_as(
                DateTrunc,
                &[s(unit), value.clone()],
                &DataType::TimestampMicros,
            );
            for count in counts {
                check(DateAdd, &[s(unit), i(count), value.clone()]);
            }
            for other in &values {
                check(DateDiff, &[s(unit), value.clone(), other.clone()]);
            }
        }
        // Month-end clamping and leap days.
        for day in [11_016, 11_046, 19_782, 19_753, -719_469] {
            for count in [-12, -1, 1, 11, 12, 48] {
                check(DateAdd, &[s(unit), i(count), ScalarValue::Date32(day)]);
            }
        }
    }
    check(
        DateAdd,
        &[s("day"), null(DataType::Int64), ScalarValue::Date32(0)],
    );
    check(DateTrunc, &[s("month"), null(DataType::TimestampMicros)]);
    check(
        DateDiff,
        &[s("day"), ScalarValue::Date32(0), null(DataType::Date32)],
    );
}

#[test]
fn numeric_casts_match_every_cast_path() {
    let targets = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ];
    let mut values = integers();
    values.extend(doubles().into_iter().map(f));
    values.extend(
        doubles()
            .into_iter()
            .map(|x| ScalarValue::Float32(x as f32)),
    );
    values.extend(
        [
            127.5,
            -128.5,
            -128.4,
            255.5,
            9_223_372_036_854_775_808.0,
            -9_223_372_036_854_775_808.0,
            18_446_744_073_709_551_616.0,
        ]
        .map(f),
    );
    let texts = [
        "0",
        " 42 ",
        "+7",
        "-0",
        "-128",
        "128",
        "255",
        "256",
        "-1",
        "300x",
        "25x",
        "1_000",
        "",
        "-",
        "+",
        "1.5",
        " -9223372036854775808",
        "9223372036854775808",
        "18446744073709551615",
        "99999999999999999999999999999999999999999",
        "٣",
        "\u{3000}12",
    ];
    values.extend(texts.map(s));
    for value in &values {
        for target in &targets {
            check_cast(value, target);
        }
    }
    let float_texts = [
        " 1e3 ", "-inf", "NaN", "infinity", "1e400", "-0", ".5", "5.", "abc", "",
    ];
    for text in float_texts {
        check_cast(&s(text), &DataType::Float64);
        check_cast(&s(text), &DataType::Float32);
    }
}

#[test]
fn numeric_casts_match_independent_expectations() {
    use DataType::*;
    use ScalarValue as V;
    let cases: [(V, DataType, Outcome); 23] = [
        (f(2.5), Int32, Ok(V::Int32(3))),
        (f(-2.5), Int32, Ok(V::Int32(-3))),
        (f(0.49999999999999994), Int64, Ok(V::Int64(0))),
        (f(-128.4), Int8, Ok(V::Int8(-128))),
        (f(127.5), Int8, Err(ErrorCode::Overflow)),
        (f(f64::NAN), Int64, Err(ErrorCode::Overflow)),
        (f(f64::INFINITY), UInt8, Err(ErrorCode::Overflow)),
        (
            f(9_223_372_036_854_775_808.0),
            Int64,
            Err(ErrorCode::Overflow),
        ),
        (
            f(-9_223_372_036_854_775_808.0),
            Int64,
            Ok(V::Int64(i64::MIN)),
        ),
        (V::Int64(256), UInt8, Err(ErrorCode::Overflow)),
        (V::Int32(-1), UInt64, Err(ErrorCode::Overflow)),
        (V::UInt64(u64::MAX), Int64, Err(ErrorCode::Overflow)),
        (s(" 42 "), Int8, Ok(V::Int8(42))),
        (s("+7"), UInt8, Ok(V::UInt8(7))),
        // Unsigned targets reject any minus sign, even on zero.
        (s("-0"), UInt8, Err(ErrorCode::TypeMismatch)),
        (s("-1"), UInt64, Err(ErrorCode::TypeMismatch)),
        // Malformed text is invalid input even when its leading digits are out of range.
        (s("300x"), Int8, Err(ErrorCode::TypeMismatch)),
        (s("25x"), UInt8, Err(ErrorCode::TypeMismatch)),
        (s("-128"), Int8, Ok(V::Int8(-128))),
        (s("128"), Int8, Err(ErrorCode::Overflow)),
        (s("1.5"), Int32, Err(ErrorCode::TypeMismatch)),
        (s(" 1e3 "), Float64, Ok(f(1000.0))),
        (s("abc"), Float32, Err(ErrorCode::TypeMismatch)),
    ];
    for (value, target, expected) in cases {
        let reference = reference_cast(&value, &target)
            .unwrap()
            .map_err(|error| error.code);
        let scalar = value.cast_to(&target).map_err(|error| error.code());
        assert!(
            same(&reference, &expected, false) && same(&scalar, &expected, false),
            "CAST({value:?} AS {target}): expected {expected:?}, reference {reference:?}, scalar {scalar:?}"
        );
    }
}

/// Every function that `reference_scalar` models.
const MODELED: [ScalarFunc; 38] = {
    use ScalarFunc::*;
    [
        Abs,
        Ceil,
        Floor,
        Trunc,
        Sign,
        Sqrt,
        Exp,
        Ln,
        Log10,
        Log2,
        Power,
        NullIf,
        Greatest,
        Least,
        Concat,
        ConcatStrict,
        ConcatWs,
        Trim,
        Ltrim,
        Rtrim,
        Substring,
        Replace,
        Translate,
        Left,
        Right,
        Reverse,
        Repeat,
        SplitPart,
        Strpos,
        Lpad,
        Rpad,
        ExtractYear,
        ExtractMonth,
        ExtractDay,
        DatePart,
        DateTrunc,
        DateDiff,
        DateAdd,
    ]
};

/// Binder-produced argument types that deliberately reach the registry, with the reason.
fn expected_fallback(func: ScalarFunc, types: &[DataType]) -> Option<&'static str> {
    use ScalarFunc::*;
    match (func, types) {
        (Concat | NullIf | Greatest | Least, _) if types.contains(&DataType::Variant) => {
            Some("Variant values have no reference ordering or text form")
        }
        (NullIf, [DataType::Utf8, DataType::Date32]) => {
            Some("text compared with a date is first parsed as a date, which is not modeled")
        }
        _ => None,
    }
}

struct Catalog(goose_ir::Schema);

impl goose_sql::SchemaProvider for Catalog {
    fn table_schema(&self, name: &str) -> Option<goose_ir::Schema> {
        (name == "t").then(|| self.0.clone())
    }
}

/// One column per argument type family, with a non-NULL sample value.
fn sample_columns() -> Vec<(&'static str, ScalarValue)> {
    use ScalarValue::*;
    let variant = Utf8("x".to_owned()).cast_to(&DataType::Variant).unwrap();
    vec![
        ("c_i8", Int8(-7)),
        ("c_i16", Int16(300)),
        ("c_i32", Int32(-70_000)),
        ("c_i64", Int64(5_000_000_000)),
        ("c_u8", UInt8(200)),
        ("c_u16", UInt16(60_000)),
        ("c_u32", UInt32(4_000_000_000)),
        ("c_u64", UInt64(10_000_000_000_000_000_000)),
        ("c_f32", Float32(2.5)),
        ("c_f64", Float64(-1.25)),
        ("c_dec", Decimal128(12_345, 10, 2)),
        ("c_wide", Decimal128(-5, 38, 10)),
        ("c_s", Utf8("  héllo, wörld 日本 ".to_owned())),
        ("c_d", Date32(19_782)),
        // 2024-02-29 12:34:56.789012
        ("c_ts", TimestampMicros(1_709_210_096_789_012)),
        ("c_b", Boolean(true)),
        ("c_bin", Binary(b"ab\x01".to_vec())),
        ("c_v", variant),
    ]
}

/// SQL expressions over every argument type family each modeled function accepts. Pairs of
/// numeric columns without a common type fail to bind and are skipped.
fn binder_expressions() -> (Vec<String>, Vec<String>) {
    let numerics = [
        "c_i8", "c_i16", "c_i32", "c_i64", "c_u8", "c_u16", "c_u32", "c_u64", "c_f32", "c_f64",
        "c_dec", "c_wide",
    ];
    let mut required = Vec::new();
    let mut optional = Vec::new();
    for x in numerics {
        for func in [
            "ABS", "CEIL", "FLOOR", "TRUNC", "SIGN", "SQRT", "EXP", "LN", "LOG10", "LOG2",
        ] {
            required.push(format!("{func}({x})"));
        }
        required.push(format!("POWER({x}, 2)"));
        required.push(format!("POWER(2, {x})"));
        for y in numerics {
            for func in ["NULLIF", "GREATEST", "LEAST"] {
                optional.push(format!("{func}({x}, {y})"));
            }
        }
    }
    let others = [
        ("c_s", "c_s"),
        ("c_d", "c_d"),
        ("c_d", "c_ts"),
        ("c_ts", "c_d"),
        ("c_ts", "c_ts"),
        ("c_b", "c_b"),
        ("c_bin", "c_bin"),
        ("c_v", "c_v"),
        ("c_v", "c_i32"),
        ("c_s", "c_d"),
    ];
    for (x, y) in others {
        required.push(format!("NULLIF({x}, {y})"));
    }
    // GREATEST and LEAST have no common type for a variant and an integer, and coercing the
    // sample text to a date would fail before the function runs.
    for (x, y) in &others[..8] {
        required.push(format!("GREATEST({x}, {y})"));
        required.push(format!("LEAST({x}, {y}, {x})"));
    }
    for (name, _) in sample_columns() {
        required.push(format!("CONCAT(c_s, {name}, NULL)"));
        required.push(format!("CONCAT_WS(', ', c_s, {name})"));
    }
    required.extend(
        [
            "CONCAT()",
            "c_s || c_s",
            "c_s || 'x'",
            "CONCAT_WS(c_s, 'a', NULL, 'b')",
            "TRIM(c_s)",
            "TRIM(BOTH ' h' FROM c_s)",
            "TRIM(LEADING ' ' FROM c_s)",
            "TRIM(TRAILING ' 本' FROM c_s)",
            "LTRIM(c_s)",
            "RTRIM(c_s, ' 本')",
            "SUBSTRING(c_s, c_i8)",
            "SUBSTRING(c_s, c_i32, c_u16)",
            "SUBSTR(c_s, 3, 4)",
            "SUBSTRING(c_s FROM 2 FOR 3)",
            "LEFT(c_s, c_i16)",
            "RIGHT(c_s, c_u8)",
            "LEFT(c_s, -3)",
            "REPLACE(c_s, 'l', 'LL')",
            "TRANSLATE(c_s, 'l', 'L')",
            "REVERSE(c_s)",
            "REPEAT(c_s, c_u8)",
            "SPLIT_PART(c_s, ',', c_i32)",
            "SPLIT_PART(c_s, ' ', 3)",
            "STRPOS(c_s, 'l')",
            "POSITION('wö' IN c_s)",
            "INSTR(c_s, '日')",
            "LPAD(c_s, 30)",
            "LPAD(c_s, c_u8, '*')",
            "RPAD(c_s, 25, 'xy')",
            "DATE_PART(c_s, c_d)",
            "DATE_TRUNC(c_s, c_ts)",
            "DATE_TRUNC('month', '2024-02-29')",
        ]
        .map(String::from),
    );
    for value in ["c_d", "c_ts"] {
        for field in [
            "YEAR",
            "MONTH",
            "DAY",
            "QUARTER",
            "WEEK",
            "DOW",
            "ISODOW",
            "DOY",
            "HOUR",
            "MINUTE",
            "SECOND",
            "MILLISECOND",
            "MICROSECOND",
        ] {
            required.push(format!("EXTRACT({field} FROM {value})"));
        }
        for unit in [
            "microsecond",
            "millisecond",
            "second",
            "minute",
            "hour",
            "day",
            "week",
            "month",
            "quarter",
            "year",
        ] {
            required.push(format!("DATE_PART('{unit}', {value})"));
            required.push(format!("DATE_TRUNC('{unit}', {value})"));
            required.push(format!("DATE_ADD('{unit}', c_i16, {value})"));
            required.push(format!("DATE_ADD('{unit}', -2, {value})"));
            for other in ["c_d", "c_ts"] {
                required.push(format!("DATE_DIFF('{unit}', {value}, {other})"));
            }
        }
    }
    (required, optional)
}

/// Collects the scalar function calls of every projection in `plan` with their input schema.
fn function_calls(plan: &goose_ir::LogicalPlan, out: &mut Vec<(Expr, goose_ir::Schema)>) {
    if let goose_ir::LogicalPlan::Project { input, exprs, .. } = plan {
        let schema = input.schema();
        for expr in exprs {
            expr.any_expr(&mut |node| {
                if matches!(node, Expr::ScalarFunction { .. }) {
                    out.push((node.clone(), schema.clone()));
                }
                false
            });
        }
    }
    for child in plan.children() {
        function_calls(child, out);
    }
}

#[test]
fn binder_argument_types_of_modeled_functions_have_a_reference() {
    let columns = sample_columns();
    let fields = columns
        .iter()
        .map(|(name, value)| goose_ir::Field::new(*name, value.data_type(), true))
        .collect();
    let catalog = Catalog(goose_ir::Schema::new(fields));
    let (required, optional) = binder_expressions();
    let mut seen = std::collections::HashSet::new();
    let mut fallbacks = std::collections::HashSet::new();
    let mut calls = 0;
    for (sql, must_bind) in required
        .iter()
        .map(|e| (e, true))
        .chain(optional.iter().map(|e| (e, false)))
    {
        let sql = format!("SELECT {sql} FROM t");
        let plan = match goose_sql::sql_to_plan(&sql, &catalog) {
            Ok(goose_sql::SqlStatement::Query(plan)) => plan,
            Err(_) if !must_bind => continue,
            Err(error) => panic!("{sql} did not bind: {}", error.message),
            Ok(_) => panic!("{sql} is not a query"),
        };
        let mut found = Vec::new();
        function_calls(&plan, &mut found);
        assert!(!found.is_empty(), "{sql} has no scalar function");
        for (call, schema) in found {
            let Expr::ScalarFunction {
                func,
                args,
                data_type,
            } = &call
            else {
                unreachable!("collected scalar function");
            };
            if !MODELED.contains(func) {
                continue;
            }
            let row: Vec<ScalarValue> = schema
                .fields()
                .iter()
                .map(|field| {
                    columns
                        .iter()
                        .find(|(name, _)| *name == field.name)
                        .unwrap_or_else(|| panic!("{sql}: unexpected input {}", field.name))
                        .1
                        .clone()
                })
                .collect();
            let values: Vec<ScalarValue> = args
                .iter()
                .map(|arg| goose_test_utils::eval_oracle_expr(arg, &schema, &row).unwrap())
                .collect();
            let types: Vec<DataType> = values.iter().map(ScalarValue::data_type).collect();
            let data_type = &if *data_type == DataType::Null {
                call.data_type(&schema).unwrap()
            } else {
                data_type.clone()
            };
            let reference = scalar_kernel_function(*func, &values, data_type)
                .map_err(|error| error.code)
                .transpose();
            calls += 1;
            seen.insert(*func);
            let Some(reference) = reference else {
                let reason = expected_fallback(*func, &types).unwrap_or_else(|| {
                    panic!("{sql}: {func}{types:?} -> {data_type} falls back to the registry")
                });
                fallbacks.insert(reason);
                continue;
            };
            assert!(
                expected_fallback(*func, &types).is_none(),
                "{sql}: {func}{types:?} is modeled; remove it from the expected fallbacks"
            );
            let registry = FuncRegistry::get()
                .eval_scalar_func(*func, &values, data_type)
                .map_err(|error| error.code);
            assert!(
                same(&reference, &registry, true),
                "{sql}: {func}{values:?} -> {data_type}: reference {reference:?}, registry {registry:?}"
            );
        }
    }
    let missing: Vec<_> = MODELED.iter().filter(|f| !seen.contains(*f)).collect();
    assert!(missing.is_empty(), "no SQL exercised {missing:?}");
    assert_eq!(
        fallbacks.len(),
        2,
        "every expected fallback must still occur"
    );
    assert!(calls > 500, "only {calls} modeled calls");
}

#[test]
fn existing_rounding_reference_matches_the_registry() {
    for value in numbers().into_iter().chain([f(1e-310), f(2.675)]) {
        check(ScalarFunc::Round, std::slice::from_ref(&value));
        for digits in [i64::MIN, -400, -6, -2, 0, 1, 2, 3, 309, 323, 400, i64::MAX] {
            check(ScalarFunc::Round, &[value.clone(), i(digits)]);
        }
    }
}
