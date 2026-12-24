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

use std::fmt;

use goose_common::IrError;

pub const MICROS_PER_DAY_I64: i64 = 86_400_000_000;
pub const MICROS_PER_DAY_I128: i128 = MICROS_PER_DAY_I64 as i128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalUnit {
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

impl TemporalUnit {
    pub fn parse(unit: &str) -> Option<Self> {
        const UNITS: [(&str, TemporalUnit); 10] = [
            ("microsecond", TemporalUnit::Microsecond),
            ("millisecond", TemporalUnit::Millisecond),
            ("second", TemporalUnit::Second),
            ("minute", TemporalUnit::Minute),
            ("hour", TemporalUnit::Hour),
            ("day", TemporalUnit::Day),
            ("week", TemporalUnit::Week),
            ("month", TemporalUnit::Month),
            ("quarter", TemporalUnit::Quarter),
            ("year", TemporalUnit::Year),
        ];
        let unit = unit.trim();
        let unit = unit.strip_suffix(['s', 'S']).unwrap_or(unit);
        UNITS
            .iter()
            .find(|(name, _)| unit.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    }

    pub fn is_calendar(self) -> bool {
        matches!(
            self,
            Self::Day | Self::Week | Self::Month | Self::Quarter | Self::Year
        )
    }
}

/// Convert days since 1970-01-01 to `(year, month, day)` using Howard Hinnant's civil calendar
/// algorithm.
pub fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = (days as i64) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year as i32, m as u32, d as u32)
}

/// Convert `(year, month, day)` to days since 1970-01-01 using Howard Hinnant's civil calendar
/// algorithm.
pub fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    days_from_civil_wide(year, month, day) as i32
}

/// Convert a valid civil date to days since the epoch without narrowing to Date32.
pub fn days_from_civil_wide(year: i32, month: u32, day: u32) -> i64 {
    let y = (year as i64) - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

pub fn write_date32(days: i32, out: &mut (impl fmt::Write + ?Sized)) -> fmt::Result {
    let (y, m, d) = civil_from_days(days);
    if y < 0 {
        write!(out, "-{:04}-{m:02}-{d:02}", y.unsigned_abs())
    } else {
        write!(out, "{y:04}-{m:02}-{d:02}")
    }
}

pub fn format_date32(days: i32) -> String {
    let mut out = String::with_capacity(10);
    write_date32(days, &mut out).expect("write to String");
    out
}

/// Writes a timestamp without a time zone, retaining up to six fractional digits.
pub fn write_timestamp_micros(us: i64, out: &mut (impl fmt::Write + ?Sized)) -> fmt::Result {
    // The full i64 microsecond range is within 107 million days of the epoch.
    let days = us.div_euclid(MICROS_PER_DAY_I64) as i32;
    let (year, month, day) = civil_from_days(days);
    if year < 0 {
        write!(out, "-{:04}", year.unsigned_abs())?;
    } else if year > 9999 {
        write!(out, "+{year}")?;
    } else {
        write!(out, "{year:04}")?;
    }
    let day_us = us.rem_euclid(MICROS_PER_DAY_I64);
    let seconds = day_us / 1_000_000;
    let (hour, minute, second) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    write!(
        out,
        "-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    )?;
    let mut fraction = (day_us % 1_000_000) as u32;
    if fraction != 0 {
        let mut digits = 6;
        while fraction.is_multiple_of(10) {
            fraction /= 10;
            digits -= 1;
        }
        write!(out, ".{fraction:0digits$}")?;
    }
    Ok(())
}

pub fn format_timestamp_micros(us: i64) -> String {
    let mut out = String::with_capacity(30);
    write_timestamp_micros(us, &mut out).expect("write to String");
    out
}

pub fn parse_date32(s: &str) -> Result<i32, IrError> {
    let invalid = || IrError::invalid_sql(format!("Invalid calendar date '{s}'"));
    let mut fields = s.trim().rsplitn(3, '-');
    let day: u32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    let month: u32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    let year: i32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(invalid());
    }
    let days = i32::try_from(days_from_civil_wide(year, month, day)).map_err(|_| invalid())?;
    if civil_from_days(days) != (year, month, day) {
        return Err(invalid());
    }
    Ok(days)
}

/// Parses an ISO date or a timestamp with an optional UTC offset.
pub fn parse_iso_timestamp_micros(raw: &str) -> Result<i64, IrError> {
    let s = raw.trim();
    let invalid = || IrError::invalid_sql(format!("Invalid timestamp '{raw}'"));
    let Some((date, time)) = s.split_once([' ', 'T', 't']) else {
        return i64::from(parse_date32(s)?)
            .checked_mul(MICROS_PER_DAY_I64)
            .ok_or_else(|| IrError::overflow("Date exceeds timestamp range"));
    };
    let mut offset = 0;
    let time = if let Some(time) = time.strip_suffix(['Z', 'z']) {
        time
    } else if let Some(index) = time.find(['+', '-']) {
        let (time, zone) = time.split_at(index);
        let zone_hours = &zone[1..];
        let (hours, minutes) = match zone_hours.split_once(':') {
            Some((h, m))
                if h.len() == 2
                    && m.len() == 2
                    && h.bytes().all(|b| b.is_ascii_digit())
                    && m.bytes().all(|b| b.is_ascii_digit()) =>
            {
                (h, m)
            }
            None if zone_hours.len() == 2 && zone_hours.bytes().all(|b| b.is_ascii_digit()) => {
                (zone_hours, "00")
            }
            None if zone_hours.len() == 4 && zone_hours.bytes().all(|b| b.is_ascii_digit()) => {
                (&zone_hours[..2], &zone_hours[2..4])
            }
            _ => return Err(invalid()),
        };
        let hours: i64 = hours
            .parse()
            .ok()
            .filter(|n| (0..24).contains(n))
            .ok_or_else(invalid)?;
        let minutes: i64 = minutes
            .parse()
            .ok()
            .filter(|n| (0..60).contains(n))
            .ok_or_else(invalid)?;
        offset = (hours * 60 + minutes) * 60 * if zone.starts_with('-') { -1 } else { 1 };
        time
    } else {
        time
    };
    let (clock, fraction) = time.split_once('.').unwrap_or((time, ""));
    let (hours, rest) = clock.split_once(':').ok_or_else(invalid)?;
    let (minutes, seconds) = match rest.split_once(':') {
        Some(parts) => parts,
        None if hours.len() == 2 && rest.len() == 2 && fraction.is_empty() => (rest, "00"),
        None => return Err(invalid()),
    };
    let hours: i64 = hours
        .parse()
        .ok()
        .filter(|n| (0..24).contains(n))
        .ok_or_else(invalid)?;
    let minutes: i64 = minutes
        .parse()
        .ok()
        .filter(|n| (0..60).contains(n))
        .ok_or_else(invalid)?;
    let seconds: i64 = seconds
        .parse()
        .ok()
        .filter(|n| (0..60).contains(n))
        .ok_or_else(invalid)?;
    if fraction.len() > 9
        || (time.contains('.') && fraction.is_empty())
        || !fraction.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let micros = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(6)
        .fold(0i128, |n, c| n * 10 + i128::from(c - b'0'));
    let timestamp = i128::from(parse_date32(date)?) * MICROS_PER_DAY_I128
        + i128::from(hours * 3600 + minutes * 60 + seconds - offset) * 1_000_000
        + micros;
    i64::try_from(timestamp)
        .map_err(|_| IrError::overflow("Timestamp exceeds i64 microsecond range"))
}
