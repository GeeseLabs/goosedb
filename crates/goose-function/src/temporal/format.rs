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

use std::fmt::Write;
use std::str::Chars;

use goose_ir::civil_from_days;
use goose_ir::types::days_from_civil_wide;
use goose_vector::TimestampMicros;

use crate::MAX_STRING_BYTES;
use crate::error::FunctionError;
use crate::temporal::DAY;
use crate::temporal::checked_day;
use crate::temporal::day_of;
use crate::temporal::iso_weekday;
use crate::temporal::iso_year_start;
use crate::temporal::timestamp;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FormatStyle {
    Posix,
    DateParse,
}

const MONTH_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const MONTH_LONG: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAY_SHORT: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const DAY_LONG: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];

enum Token {
    Literal(char),
    Directive(char),
}

#[derive(Clone)]
struct Format<'a> {
    source: Chars<'a>,
    expanded: Chars<'static>,
    style: FormatStyle,
}

impl<'a> Format<'a> {
    fn new(format: &'a str, style: FormatStyle) -> Self {
        Self {
            source: format.chars(),
            expanded: "".chars(),
            style,
        }
    }

    fn token(&mut self) -> Option<Token> {
        let (first, expanded) = match self.expanded.next() {
            Some(ch) => (ch, true),
            None => (self.source.next()?, false),
        };
        if first != '%' {
            return Some(Token::Literal(first));
        }
        let directive = if expanded {
            self.expanded.next()
        } else {
            self.source.next()
        }
        .unwrap_or('\0');
        let expansion = match (directive, self.style) {
            ('F', FormatStyle::Posix) => "%Y-%m-%d",
            ('T', FormatStyle::Posix) => "%H:%M:%S",
            ('T', FormatStyle::DateParse) => "%H:%i:%S",
            ('R', FormatStyle::Posix) => "%H:%M",
            ('r', FormatStyle::DateParse) => "%h:%i:%s %p",
            ('%', _) => return Some(Token::Literal('%')),
            (d, _) => return Some(Token::Directive(d)),
        };
        self.expanded = expansion.chars();
        self.token()
    }
}

// These directives always emit two ASCII digits. Avoid constructing a
// formatting context for each component of every timestamp.
fn two_digits(out: &mut String, value: i64) -> std::fmt::Result {
    out.push(char::from(b'0' + (value / 10) as u8));
    out.push(char::from(b'0' + (value % 10) as u8));
    Ok(())
}

pub(crate) fn format_into(
    micros: i128,
    fmt: &str,
    out: &mut String,
) -> exn::Result<(), FunctionError> {
    let day = day_of(micros)?;
    let (year, month, month_day) = civil_from_days(day);
    let time = micros.rem_euclid(DAY) as i64;
    let hour = time / 3_600_000_000;
    let minute = time / 60_000_000 % 60;
    let second = time / 1_000_000 % 60;
    let mut fmt = Format::new(fmt, FormatStyle::Posix);
    out.clear();
    while let Some(token) = fmt.token() {
        let result = match token {
            Token::Literal(c) => {
                out.push(c);
                Ok(())
            }
            Token::Directive(c) => match c {
                'Y' if year < 0 => write!(out, "-{:04}", -i64::from(year)),
                'Y' => write!(out, "{year:04}"),
                'y' => two_digits(out, i64::from(year.rem_euclid(100))),
                'm' => two_digits(out, i64::from(month)),
                'b' | 'h' => out.write_str(MONTH_SHORT[month as usize - 1]),
                'B' => out.write_str(MONTH_LONG[month as usize - 1]),
                'a' => out.write_str(DAY_SHORT[iso_weekday(i64::from(day)) as usize - 1]),
                'A' => out.write_str(DAY_LONG[iso_weekday(i64::from(day)) as usize - 1]),
                'd' => two_digits(out, i64::from(month_day)),
                'e' => write!(out, "{month_day:2}"),
                'H' => two_digits(out, hour),
                'I' => two_digits(out, (hour + 11) % 12 + 1),
                'p' => out.write_str(if hour >= 12 { "PM" } else { "AM" }),
                'M' => two_digits(out, minute),
                'S' => two_digits(out, second),
                'f' => write!(out, "{:06}", time % 1_000_000),
                'j' => write!(
                    out,
                    "{:03}",
                    i64::from(day) - days_from_civil_wide(year, 1, 1) + 1
                ),
                'w' => write!(out, "{}", iso_weekday(i64::from(day)) % 7),
                'u' => write!(out, "{}", iso_weekday(i64::from(day))),
                _ => exn::bail!(FunctionError::invalid_sql(
                    "Unsupported STRFTIME format directive"
                )),
            },
        };
        result.map_err(|_| FunctionError::overflow("Could not format timestamp"))?;
        if out.len() > MAX_STRING_BYTES {
            exn::bail!(FunctionError::overflow("STRFTIME result exceeds 16 MiB"));
        }
    }
    Ok(())
}

#[derive(Default)]
struct Parts {
    year: Option<i32>,
    iso_year: Option<i32>,
    iso_week: Option<u32>,
    month: Option<u32>,
    day: Option<u32>,
    ordinal: Option<u32>,
    weekday: Option<u32>,
    hour: Option<u32>,
    hour12: Option<u32>,
    pm: Option<bool>,
    minute: Option<u32>,
    second: Option<u32>,
    micros: Option<u32>,
}

impl Parts {
    fn finish(self, style: FormatStyle) -> Option<TimestampMicros> {
        let year = self.year.unwrap_or(match style {
            FormatStyle::Posix => 1900,
            FormatStyle::DateParse => 1970,
        });
        let day = if self.iso_year.is_some() || self.iso_week.is_some() {
            let iso_year = self.iso_year?;
            let iso_week = i64::from(self.iso_week?);
            let start = iso_year_start(iso_year);
            let first = start + (iso_week - 1) * 7;
            if first >= iso_year_start(iso_year + 1) {
                return None;
            }
            let day = i32::try_from(first + i64::from(self.weekday.unwrap_or(1)) - 1).ok()?;
            let (y, m, d) = civil_from_days(day);
            let ordinal = i64::from(day) - days_from_civil_wide(y, 1, 1) + 1;
            if self.year.is_some_and(|v| v != y)
                || self.month.is_some_and(|v| v != m)
                || self.day.is_some_and(|v| v != d)
                || self.ordinal.is_some_and(|v| i64::from(v) != ordinal)
            {
                return None;
            }
            day
        } else if let Some(ordinal) = self.ordinal {
            let days = days_from_civil_wide(year, 1, 1) + i64::from(ordinal) - 1;
            let days = i32::try_from(days).ok()?;
            let (y, m, d) = civil_from_days(days);
            if y != year || self.month.is_some_and(|v| v != m) || self.day.is_some_and(|v| v != d) {
                return None;
            }
            days
        } else {
            checked_day(year, self.month.unwrap_or(1), self.day.unwrap_or(1))?
        };
        if self
            .weekday
            .is_some_and(|w| i64::from(w) != iso_weekday(i64::from(day)))
        {
            return None;
        }
        let mut hour = self.hour.unwrap_or(0);
        if let Some(hour12) = self.hour12 {
            let from_12h = hour12 % 12 + if self.pm.unwrap_or(false) { 12 } else { 0 };
            if self.hour.is_some_and(|h| h != from_12h) {
                return None;
            }
            hour = from_12h;
        } else if self.pm.is_some() {
            return None;
        }
        let seconds = hour * 3600 + self.minute.unwrap_or(0) * 60 + self.second.unwrap_or(0);
        timestamp(
            i128::from(day) * DAY
                + i128::from(seconds) * 1_000_000
                + i128::from(self.micros.unwrap_or(0)),
        )
        .ok()
    }
}

fn name(text: &mut &str, choices: &[&str]) -> Option<u32> {
    for (index, choice) in choices.iter().enumerate() {
        if text
            .get(..choice.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(choice))
        {
            *text = &text[choice.len()..];
            return Some(index as u32 + 1);
        }
    }
    None
}

fn number(text: &mut &str, low: usize, high: usize) -> Option<(u32, usize)> {
    let digits = text
        .bytes()
        .take(high)
        .take_while(u8::is_ascii_digit)
        .count();
    if digits < low {
        return None;
    }
    let (head, rest) = text.split_at(digits);
    *text = rest;
    Some((head.parse().ok()?, digits))
}

fn component(text: &mut &str, width: usize, min: u32, max: u32) -> Option<u32> {
    let (value, _) = number(text, 1, width)?;
    (min..=max).contains(&value).then_some(value)
}

fn set<T: Copy + Eq>(slot: &mut Option<T>, value: T) -> Option<()> {
    if slot.is_some_and(|v| v != value) {
        return None;
    }
    *slot = Some(value);
    Some(())
}

pub(crate) fn parse(mut text: &str, fmt: &str, style: FormatStyle) -> Option<TimestampMicros> {
    let mut fmt = Format::new(fmt, style);
    let mut parts = Parts::default();
    while let Some(token) = fmt.token() {
        let d = match token {
            Token::Literal(c) => {
                text = text.strip_prefix(c)?;
                continue;
            }
            Token::Directive(d) => d,
        };
        match d {
            'Y' => {
                let negative = style == FormatStyle::Posix && text.starts_with('-');
                if negative || (style == FormatStyle::Posix && text.starts_with('+')) {
                    text = &text[1..];
                }
                // Timestamp years need up to six digits. Keep compact %Y%m%d unambiguous.
                let delimited = match fmt.clone().token() {
                    None => true,
                    Some(Token::Literal(c)) => !c.is_ascii_digit(),
                    Some(Token::Directive(c)) => matches!(c, 'a' | 'A' | 'b' | 'B' | 'h' | 'p'),
                };
                let width = if style == FormatStyle::Posix && delimited {
                    6
                } else {
                    4
                };
                let year = number(&mut text, 4, width)?.0 as i32;
                set(&mut parts.year, if negative { -year } else { year })?;
            }
            'y' => {
                let year = number(&mut text, 2, 2)?.0 as i32;
                let cutoff = if style == FormatStyle::DateParse {
                    70
                } else {
                    69
                };
                set(
                    &mut parts.year,
                    year + if year >= cutoff { 1900 } else { 2000 },
                )?;
            }
            'a' => set(&mut parts.weekday, name(&mut text, &DAY_SHORT)?)?,
            'b' => set(&mut parts.month, name(&mut text, &MONTH_SHORT)?)?,
            'A' if style == FormatStyle::Posix => {
                set(&mut parts.weekday, name(&mut text, &DAY_LONG)?)?
            }
            'B' if style == FormatStyle::Posix => {
                set(&mut parts.month, name(&mut text, &MONTH_LONG)?)?
            }
            'h' if style == FormatStyle::Posix => {
                set(&mut parts.month, name(&mut text, &MONTH_SHORT)?)?
            }
            'm' => set(&mut parts.month, component(&mut text, 2, 1, 12)?)?,
            'd' | 'e' => {
                if d == 'e' {
                    text = text.trim_start_matches(' ');
                }
                set(&mut parts.day, component(&mut text, 2, 1, 31)?)?;
            }
            'H' => set(&mut parts.hour, component(&mut text, 2, 0, 23)?)?,
            'I' => set(&mut parts.hour12, component(&mut text, 2, 1, 12)?)?,
            'p' => {
                let marker = text.get(..2)?;
                let pm = marker.eq_ignore_ascii_case("PM");
                if !pm && !marker.eq_ignore_ascii_case("AM") {
                    return None;
                }
                set(&mut parts.pm, pm)?;
                text = &text[2..];
            }
            'M' if style == FormatStyle::Posix => {
                set(&mut parts.minute, component(&mut text, 2, 0, 59)?)?;
            }
            'S' => set(&mut parts.second, component(&mut text, 2, 0, 59)?)?,
            'f' => {
                let (fraction, digits) = number(
                    &mut text,
                    1,
                    if style == FormatStyle::DateParse {
                        9
                    } else {
                        6
                    },
                )?;
                let micros = if digits > 6 {
                    fraction / 10_u32.pow((digits - 6) as u32)
                } else {
                    fraction * 10_u32.pow((6 - digits) as u32)
                };
                set(&mut parts.micros, micros)?;
            }
            'j' => set(&mut parts.ordinal, component(&mut text, 3, 1, 366)?)?,
            'w' if style == FormatStyle::Posix => {
                let v = component(&mut text, 1, 0, 6)?;
                set(&mut parts.weekday, if v == 0 { 7 } else { v })?;
            }
            'u' if style == FormatStyle::Posix => {
                set(&mut parts.weekday, component(&mut text, 1, 1, 7)?)?;
            }
            _ if style == FormatStyle::DateParse => {
                parse_date_part(d, &mut text, &mut parts)?;
            }
            _ => return None,
        }
    }
    if !text.is_empty() {
        return None;
    }
    parts.finish(style)
}

fn parse_date_part(directive: char, text: &mut &str, parts: &mut Parts) -> Option<()> {
    match directive {
        'c' => set(&mut parts.month, component(text, 2, 1, 12)?),
        'k' => set(&mut parts.hour, component(text, 2, 0, 23)?),
        'h' | 'l' => set(&mut parts.hour12, component(text, 2, 1, 12)?),
        'i' => set(&mut parts.minute, component(text, 2, 0, 59)?),
        's' => set(&mut parts.second, component(text, 2, 0, 59)?),
        'M' => set(&mut parts.month, name(text, &MONTH_LONG)?),
        'W' => set(&mut parts.weekday, name(text, &DAY_LONG)?),
        'x' => set(&mut parts.iso_year, number(text, 4, 4)?.0 as i32),
        'v' => set(&mut parts.iso_week, component(text, 2, 1, 53)?),
        _ => None,
    }
}
