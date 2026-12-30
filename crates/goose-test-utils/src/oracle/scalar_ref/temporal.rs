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

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;

use crate::TestUtilError;
use crate::oracle::scalar_ref::Reference;
use crate::oracle::scalar_ref::null;

const MICROS_PER_DAY: i128 = 86_400_000_000;
/// Every 400-year Gregorian cycle has exactly 97 leap years.
const DAYS_PER_400_YEARS: i64 = 400 * 365 + 97;

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn year_days(year: i64) -> i64 {
    if is_leap(year) { 366 } else { 365 }
}

fn month_days(year: i64, month: u32) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Converts days since 1970-01-01 to `(year, month, day)` by skipping whole 400-year cycles
/// and then walking years and months.
pub fn civil(days: i64) -> (i64, u32, u32) {
    let mut year = 1970 + 400 * days.div_euclid(DAYS_PER_400_YEARS);
    let mut rest = days.rem_euclid(DAYS_PER_400_YEARS);
    while rest >= year_days(year) {
        rest -= year_days(year);
        year += 1;
    }
    let mut month = 1;
    while rest >= month_days(year, month) {
        rest -= month_days(year, month);
        month += 1;
    }
    (year, month, rest as u32 + 1)
}

/// Inverse of [`civil`] for a valid date.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let cycles = (year - 1970).div_euclid(400);
    let mut days = cycles * DAYS_PER_400_YEARS;
    for y in 1970 + 400 * cycles..year {
        days += year_days(y);
    }
    for m in 1..month {
        days += month_days(year, m);
    }
    days + i64::from(day) - 1
}

/// ISO weekday, Monday = 1 through Sunday = 7; 1970-01-01 was a Thursday.
fn iso_weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

/// ISO-8601 week number: the week belongs to the year that contains its Thursday.
fn iso_week(days: i64) -> i64 {
    let thursday = days - iso_weekday(days) + 4;
    let (year, ..) = civil(thursday);
    (thursday - days_from_civil(year, 1, 1)) / 7 + 1
}

#[derive(Clone, Copy, PartialEq)]
enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    /// Case-insensitive unit name with surrounding whitespace and one optional plural `s`.
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        let text = text.strip_suffix(['s', 'S']).unwrap_or(text);
        Some(match text.to_ascii_lowercase().as_str() {
            "microsecond" => Self::Microsecond,
            "millisecond" => Self::Millisecond,
            "second" => Self::Second,
            "minute" => Self::Minute,
            "hour" => Self::Hour,
            "day" => Self::Day,
            "week" => Self::Week,
            "month" => Self::Month,
            "quarter" => Self::Quarter,
            "year" => Self::Year,
            _ => return None,
        })
    }

    /// Width in microseconds for units that do not depend on the calendar.
    fn micros(self) -> Option<i128> {
        Some(match self {
            Self::Microsecond => 1,
            Self::Millisecond => 1_000,
            Self::Second => 1_000_000,
            Self::Minute => 60_000_000,
            Self::Hour => 3_600_000_000,
            Self::Day => MICROS_PER_DAY,
            Self::Week => 7 * MICROS_PER_DAY,
            Self::Month | Self::Quarter | Self::Year => return None,
        })
    }

    fn months(self) -> i128 {
        match self {
            Self::Quarter => 3,
            Self::Year => 12,
            _ => 1,
        }
    }
}

fn date_overflow() -> exn::Exn<TestUtilError> {
    TestUtilError::overflow("Date or timestamp overflow").into()
}

pub(crate) fn temporal_micros(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Date32(days) => Some(i128::from(*days) * MICROS_PER_DAY),
        ScalarValue::TimestampMicros(micros) => Some(i128::from(*micros)),
        _ => None,
    }
}

pub(crate) fn split_micros(micros: i128) -> (i64, i128) {
    // Timestamps and dates both span far fewer than 2^63 days.
    (
        micros.div_euclid(MICROS_PER_DAY) as i64,
        micros.rem_euclid(MICROS_PER_DAY),
    )
}

/// Months since year 0 for the month containing `micros`.
fn month_number(micros: i128) -> i128 {
    let (year, month, _) = civil(split_micros(micros).0);
    i128::from(year) * 12 + i128::from(month) - 1
}

/// Day number of `day` (clamped to the month's length) in month number `months`; the year and
/// the day number must fit the engine's 32-bit date range.
fn month_day(months: i128, day: u32) -> exn::Result<i64, TestUtilError> {
    let year = i64::try_from(months.div_euclid(12))
        .ok()
        .filter(|y| i32::try_from(*y).is_ok())
        .ok_or_else(date_overflow)?;
    let month = months.rem_euclid(12) as u32 + 1;
    let day = i64::from(day).min(month_days(year, month)) as u32;
    let days = days_from_civil(year, month, day);
    i32::try_from(days).map_err(|_| date_overflow())?;
    Ok(days)
}

fn temporal_output(micros: i128, target: &DataType) -> Reference {
    let result = match target {
        DataType::Date32 => i32::try_from(micros.div_euclid(MICROS_PER_DAY))
            .map(ScalarValue::Date32)
            .map_err(|_| date_overflow())?,
        DataType::TimestampMicros => i64::try_from(micros)
            .map(ScalarValue::TimestampMicros)
            .map_err(|_| date_overflow())?,
        _ => return Ok(None),
    };
    Ok(Some(result))
}

/// An unrecognized unit or field name is invalid SQL, not a NULL result.
fn unknown_unit(unit: &str) -> TestUtilError {
    TestUtilError::invalid_sql(format!("Unsupported temporal unit '{unit}'"))
}

pub(crate) fn temporal(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    use ScalarValue::Date32;
    use ScalarValue::Int64;
    use ScalarValue::Utf8;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    match (func, values) {
        (ExtractYear | ExtractMonth | ExtractDay, [Date32(days)]) => {
            let (year, month, day) = civil(i64::from(*days));
            Ok(Some(ScalarValue::Int32(match func {
                ExtractYear => year as i32,
                ExtractMonth => month as i32,
                _ => day as i32,
            })))
        }
        (DatePart, [Utf8(part), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let part = Part::parse(part).ok_or_else(|| unknown_unit(part))?;
            Ok(Some(Int64(part.extract(micros))))
        }
        (DateTrunc, [Utf8(unit), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            let start = if unit == Unit::Week {
                let (days, _) = split_micros(micros);
                i128::from(days - iso_weekday(days) + 1) * MICROS_PER_DAY
            } else if let Some(width) = unit.micros() {
                micros.div_euclid(width) * width
            } else {
                let months = month_number(micros).div_euclid(unit.months()) * unit.months();
                i128::from(month_day(months, 1)?) * MICROS_PER_DAY
            };
            temporal_output(start, target)
        }
        (DateAdd, [Utf8(unit), Int64(count), value]) => {
            let Some(micros) = temporal_micros(value) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            let shifted = if let Some(width) = unit.micros() {
                micros + width * i128::from(*count)
            } else {
                let (days, time) = split_micros(micros);
                let months = month_number(micros) + unit.months() * i128::from(*count);
                i128::from(month_day(months, civil(days).2)?) * MICROS_PER_DAY + time
            };
            temporal_output(shifted, target)
        }
        (DateDiff, [Utf8(unit), start, end]) => {
            let (Some(start), Some(end)) = (temporal_micros(start), temporal_micros(end)) else {
                return Ok(None);
            };
            let unit = Unit::parse(unit).ok_or_else(|| unknown_unit(unit))?;
            // Count the unit boundaries crossed. Weeks start on Monday, and day -3
            // (1969-12-29) is a Monday, so `monday + 3` is a multiple of seven.
            let index = |micros: i128| match unit {
                Unit::Week => {
                    let (days, _) = split_micros(micros);
                    let monday = days - iso_weekday(days) + 1;
                    i128::from(monday + 3) / 7
                }
                _ => match unit.micros() {
                    Some(width) => micros.div_euclid(width),
                    None => month_number(micros).div_euclid(unit.months()),
                },
            };
            let delta = i64::try_from(index(end) - index(start)).map_err(|_| date_overflow())?;
            Ok(Some(Int64(delta)))
        }
        _ => Ok(None),
    }
}

/// A DATE_PART field.
#[derive(Clone, Copy)]
enum Part {
    IsoWeekday,
    /// Sunday = 0 through Saturday = 6.
    Weekday,
    DayOfYear,
    Unit(Unit),
}

impl Part {
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        Some(match text.to_ascii_lowercase().as_str() {
            "isodow" => Self::IsoWeekday,
            "dow" | "dayofweek" => Self::Weekday,
            "doy" | "dayofyear" => Self::DayOfYear,
            _ => Self::Unit(Unit::parse(text)?),
        })
    }

    fn extract(self, micros: i128) -> i64 {
        let (days, time) = split_micros(micros);
        let (year, month, day) = civil(days);
        match self {
            Self::IsoWeekday => iso_weekday(days),
            Self::Weekday => iso_weekday(days) % 7,
            Self::DayOfYear => days - days_from_civil(year, 1, 1) + 1,
            Self::Unit(Unit::Year) => year,
            Self::Unit(Unit::Quarter) => i64::from((month - 1) / 3 + 1),
            Self::Unit(Unit::Month) => i64::from(month),
            Self::Unit(Unit::Week) => iso_week(days),
            Self::Unit(Unit::Day) => i64::from(day),
            Self::Unit(Unit::Hour) => (time / 3_600_000_000) as i64,
            Self::Unit(Unit::Minute) => (time / 60_000_000 % 60) as i64,
            Self::Unit(Unit::Second) => (time / 1_000_000 % 60) as i64,
            // Milliseconds and microseconds include the whole seconds of the minute.
            Self::Unit(Unit::Millisecond) => (time / 1_000 % 60_000) as i64,
            Self::Unit(Unit::Microsecond) => (time % 60_000_000) as i64,
        }
    }
}
