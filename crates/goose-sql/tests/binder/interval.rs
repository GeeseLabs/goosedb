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

//! Interval quantity spellings must agree whether the number is bare, signed,
//! parenthesized or quoted.

use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_sql::FuncRegistry;

use super::support::bind;
use super::support::bind_error;

fn constants(sql: &str) -> Vec<ScalarValue> {
    let plan = bind(sql);
    let LogicalPlan::Project { exprs, .. } = &plan else {
        panic!("{sql}: expected a projection, got {plan:?}");
    };
    exprs
        .iter()
        .map(|expr| {
            FuncRegistry::get()
                .eval_constant_expr(expr)
                .unwrap_or_else(|| panic!("{sql}: {expr} is not constant"))
        })
        .collect()
}

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// `2024-01-10 00:00:00` in microseconds since the Unix epoch.
const BASE: i64 = 1_704_844_800_000_000;

#[test]
fn fractional_quantities_keep_their_fraction_in_every_spelling() {
    for (quantity, unit, micros) in [
        ("1.5", "DAY", 36 * HOUR),
        ("+1.5", "DAY", 36 * HOUR),
        ("-1.5", "DAY", -36 * HOUR),
        ("(1.5)", "DAY", 36 * HOUR),
        ("(-1.5)", "DAY", -36 * HOUR),
        ("-(-1.5)", "DAY", 36 * HOUR),
        ("-0.5", "HOUR", -HOUR / 2),
        ("-1.5e0", "DAY", -36 * HOUR),
        ("'-1.5'", "DAY", -36 * HOUR),
        ("-2", "DAY", -2 * DAY),
        ("(2)", "DAY", 2 * DAY),
    ] {
        let sql =
            format!("SELECT TIMESTAMP '2024-01-10 00:00:00' + INTERVAL {quantity} {unit} AS r");
        assert_eq!(
            constants(&sql),
            [ScalarValue::TimestampMicros(BASE + micros)],
            "{sql}"
        );
    }
}

#[test]
fn subtraction_negates_a_signed_fraction_once() {
    assert_eq!(
        constants("SELECT TIMESTAMP '2024-01-10 00:00:00' - INTERVAL -1.5 DAY"),
        [ScalarValue::TimestampMicros(BASE + 36 * HOUR)]
    );
}

#[test]
fn fractional_months_are_rejected_in_every_spelling() {
    for quantity in ["1.5", "-1.5", "+1.5", "(1.5)", "'1.5'", "'-1.5'"] {
        let sql = format!("SELECT DATE '2024-01-10' + INTERVAL {quantity} MONTH");
        let error = bind_error(&sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(
            error.message, "Interval precision exceeds supported duration",
            "{sql}"
        );
    }
}

#[test]
fn malformed_interval_text_has_a_specific_diagnostic() {
    for (text, message) in [
        ("", "Empty interval"),
        ("1", "Missing interval unit"),
        ("1 fortnight", "Invalid interval unit 'fortnight'"),
        ("- 1 week", "Invalid interval quantity"),
        ("-+1.5 week", "Invalid fractional interval"),
        ("1. day", "Invalid fractional interval"),
        (
            "1.00000000000000000000000000000000000000000 day",
            "Interval precision exceeds supported duration",
        ),
    ] {
        let sql = format!("SELECT DATE '2024-01-10' + INTERVAL '{text}'");
        assert_eq!(bind_error(&sql).message, message, "{sql}");
    }
}

#[test]
fn intervals_are_only_valid_as_widths() {
    for (sql, message) in [
        (
            "SELECT INTERVAL '1 day'",
            "An INTERVAL value requires temporal arithmetic, a bucket width or a series step",
        ),
        (
            "SELECT INTERVAL '1 day' - DATE '2024-01-10'",
            "Cannot subtract a temporal value from an interval",
        ),
    ] {
        assert_eq!(bind_error(sql).message, message, "{sql}");
    }
}
