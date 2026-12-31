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
use crate::oracle::scalar_ref::integer;
use crate::oracle::scalar_ref::null;
use crate::oracle::scalar_ref::temporal::civil;
use crate::oracle::scalar_ref::temporal::split_micros;

/// Largest string, in bytes, that a scalar function may produce.
const MAX_STRING_BYTES: u128 = 16 * 1024 * 1024;

fn string_overflow() -> Reference {
    Err(TestUtilError::overflow("String result exceeds 16 MiB").into())
}

fn bounded(text: String) -> Reference {
    if text.len() as u128 > MAX_STRING_BYTES {
        return string_overflow();
    }
    Ok(Some(ScalarValue::Utf8(text)))
}

/// Returns the text arguments, with `None` for NULL, or `None` if any argument is not text.
fn texts(values: &[ScalarValue]) -> Option<Vec<Option<&str>>> {
    values
        .iter()
        .map(|value| match value {
            ScalarValue::Utf8(text) => Some(Some(text.as_str())),
            ScalarValue::Null(_) => Some(None),
            _ => None,
        })
        .collect()
}

pub(crate) fn concat(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    if func == ScalarFunc::Concat {
        // CONCAT accepts any type, formats each value as text and skips NULLs.
        let mut out = String::new();
        for value in values.iter().filter(|value| !value.is_null()) {
            let Some(text) = display(value) else {
                return Ok(None);
            };
            out.push_str(&text);
        }
        return bounded(out);
    }
    let Some(parts) = texts(values) else {
        return Ok(None);
    };
    match (func, parts.as_slice()) {
        // `||` propagates NULLs; flattened N-ary chains preserve left-to-right overflow before
        // any later NULL.
        (ScalarFunc::ConcatStrict, parts) if parts.len() >= 2 => {
            let mut out = String::new();
            for part in parts {
                let Some(s) = part else {
                    return null(target);
                };
                if out.len().saturating_add(s.len()) > goose_function::MAX_STRING_BYTES {
                    return bounded(format!("{out}{s}"));
                }
                out.push_str(s);
            }
            bounded(out)
        }
        // CONCAT_WS returns NULL only for a NULL separator and skips NULL values.
        (ScalarFunc::ConcatWs, [None, ..]) => null(&DataType::Utf8),
        (ScalarFunc::ConcatWs, [Some(separator), rest @ ..]) => {
            let kept: Vec<&str> = rest.iter().flatten().copied().collect();
            bounded(kept.join(separator))
        }
        _ => Ok(None),
    }
}

/// Text form of a value: shortest round-trip digits for floats, every scale digit for
/// decimals, `\x` and lowercase hex for bytes, and ISO dates and timestamps with trailing
/// fractional zeros removed. Variants are not modeled, nor are dates and timestamps outside
/// years 0000-9999, whose extended-year notation is not part of the reference.
fn display(value: &ScalarValue) -> Option<String> {
    use std::fmt::Write;
    Some(match value {
        ScalarValue::Utf8(text) => text.clone(),
        ScalarValue::Boolean(b) => b.to_string(),
        ScalarValue::Float32(x) => x.to_string(),
        ScalarValue::Float64(x) => x.to_string(),
        ScalarValue::Decimal128(c, _, s) if (0..=38).contains(s) => {
            let unit = 10u128.pow(*s as u32);
            let (whole, fraction) = (c.unsigned_abs() / unit, c.unsigned_abs() % unit);
            let sign = if *c < 0 { "-" } else { "" };
            if *s == 0 {
                format!("{sign}{whole}")
            } else {
                format!("{sign}{whole}.{fraction:0width$}", width = *s as usize)
            }
        }
        ScalarValue::Date32(days) => date_text(i64::from(*days))?,
        ScalarValue::TimestampMicros(micros) => {
            let (days, time) = split_micros(i128::from(*micros));
            let seconds = time / 1_000_000;
            let mut out = format!(
                "{} {:02}:{:02}:{:02}",
                date_text(days)?,
                seconds / 3600,
                seconds / 60 % 60,
                seconds % 60
            );
            let fraction = format!("{:06}", time % 1_000_000);
            let fraction = fraction.trim_end_matches('0');
            if !fraction.is_empty() {
                out.push('.');
                out.push_str(fraction);
            }
            out
        }
        ScalarValue::Binary(bytes) => {
            let mut out = String::from("\\x");
            for byte in bytes {
                write!(out, "{byte:02x}").expect("write to String");
            }
            out
        }
        other => integer(other)?.to_string(),
    })
}

fn date_text(days: i64) -> Option<String> {
    let (year, month, day) = civil(days);
    (0..=9999)
        .contains(&year)
        .then(|| format!("{year:04}-{month:02}-{day:02}"))
}

pub(crate) fn basic_text(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    let result = match (func, values) {
        (Upper, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_uppercase()),
        (Lower, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_lowercase()),
        (Length, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.chars().count() as i32),
        (OctetLength, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.len() as i32),
        (Length | OctetLength, [ScalarValue::Binary(value)]) => {
            ScalarValue::Int32(value.len() as i32)
        }
        (StartsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.starts_with(needle))
        }
        (EndsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.ends_with(needle))
        }
        (Contains, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.contains(needle))
        }
        _ => exn::bail!(TestUtilError::type_mismatch(format!(
            "Invalid arguments for {func}"
        ))),
    };
    Ok(Some(result))
}

pub(crate) fn text(func: ScalarFunc, values: &[ScalarValue], target: &DataType) -> Reference {
    use ScalarFunc::*;
    use ScalarValue::Int64;
    use ScalarValue::Utf8;
    if values.iter().any(ScalarValue::is_null) {
        return null(target);
    }
    let result = match (func, values) {
        (Trim | Ltrim | Rtrim, [Utf8(s)]) => trim(s, None, func),
        (Trim | Ltrim | Rtrim, [Utf8(s), Utf8(set)]) => trim(s, Some(set), func),
        (Substring, [Utf8(s), Int64(start)]) => substring(s, *start, None),
        (Substring, [Utf8(s), Int64(start), Int64(len)]) => substring(s, *start, Some(*len)),
        (Left | Right, [Utf8(s), Int64(n)]) => edge(s, *n, func == Left),
        (Reverse, [Utf8(s)]) => s.chars().rev().collect(),
        (Strpos, [Utf8(s), Utf8(needle)]) => return Ok(Some(Int64(strpos(s, needle)))),
        (SplitPart, [Utf8(s), Utf8(delimiter), Int64(index)]) => {
            split_part(s, delimiter, *index).to_owned()
        }
        (Replace, [Utf8(s), Utf8(from), Utf8(to)]) => return bounded(replace(s, from, to)),
        (Translate, [Utf8(s), Utf8(from), Utf8(to)]) => translate(s, from, to),
        (Repeat, [Utf8(s), Int64(n)]) => {
            let count = (*n).max(0) as u128;
            if s.len() as u128 * count > MAX_STRING_BYTES {
                return string_overflow();
            }
            s.repeat(count as usize)
        }
        (Lpad | Rpad, [Utf8(s), Int64(n)]) => return pad(s, *n, " ", func == Lpad),
        (Lpad | Rpad, [Utf8(s), Int64(n), Utf8(fill)]) => return pad(s, *n, fill, func == Lpad),
        _ => return Ok(None),
    };
    Ok(Some(Utf8(result)))
}

/// Trims any character of `set`, or by default every Unicode whitespace character (such as
/// U+3000), since text in any script may be padded with its own spaces.
fn trim(s: &str, set: Option<&str>, func: ScalarFunc) -> String {
    let strip = |ch: char| set.map_or(ch.is_whitespace(), |set| set.chars().any(|c| c == ch));
    let chars: Vec<char> = s.chars().collect();
    let (mut lo, mut hi) = (0, chars.len());
    if func != ScalarFunc::Rtrim {
        while lo < hi && strip(chars[lo]) {
            lo += 1;
        }
    }
    if func != ScalarFunc::Ltrim {
        while hi > lo && strip(chars[hi - 1]) {
            hi -= 1;
        }
    }
    chars[lo..hi].iter().collect()
}

/// Positions count characters from 1; a negative start counts back from the end. A negative
/// length selects the characters before the start, as the SQL reference documents for
/// SUBSTRING, and the range is clipped to the string.
fn substring(s: &str, start: i64, len: Option<i64>) -> String {
    let chars: Vec<char> = s.chars().collect();
    let n = chars.len() as i128;
    let first = if start < 0 {
        n + i128::from(start)
    } else {
        i128::from(start) - 1
    };
    let (lo, hi) = match len {
        None => (first, n),
        Some(len) => {
            let end = first + i128::from(len);
            (first.min(end), first.max(end))
        }
    };
    let clip = |i: i128| i.clamp(0, n) as usize;
    chars[clip(lo)..clip(hi)].iter().collect()
}

/// LEFT keeps the first `n` characters and RIGHT the last `n`; a negative `n` drops `|n|`
/// characters from the opposite end.
fn edge(s: &str, n: i64, left: bool) -> String {
    let chars: Vec<char> = s.chars().collect();
    let len = chars.len() as i128;
    let n = i128::from(n);
    let keep = if n >= 0 { n.min(len) } else { (len + n).max(0) };
    let keep = keep as usize;
    let kept = if left {
        &chars[..keep]
    } else {
        &chars[chars.len() - keep..]
    };
    kept.iter().collect()
}

/// 1-based character position of the first match, 1 for an empty needle, 0 if absent.
fn strpos(s: &str, needle: &str) -> i64 {
    let starts = s.char_indices().map(|(at, _)| at).chain([s.len()]);
    for (position, at) in starts.enumerate() {
        if s[at..].starts_with(needle) {
            return position as i64 + 1;
        }
    }
    0
}

/// Non-overlapping, left-to-right replacement. An empty pattern leaves the text unchanged.
fn replace(s: &str, from: &str, to: &str) -> String {
    if from.is_empty() {
        return s.to_owned();
    }
    let mut out = String::new();
    let mut rest = s;
    while let Some(ch) = rest.chars().next() {
        if rest.starts_with(from) {
            out.push_str(to);
            rest = &rest[from.len()..];
        } else {
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    out
}

/// Single-pass character-by-character translation: each character's first index in `from`
/// maps to the corresponding character in `to`, or deletes the character if `to` is shorter.
fn translate(s: &str, from: &str, to: &str) -> String {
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

/// Field `index` counted from 1, or from the end when negative; 0 and missing fields are empty.
/// An empty delimiter leaves the whole text as the only field.
fn split_part<'a>(s: &'a str, delimiter: &str, index: i64) -> &'a str {
    let fields: Vec<&str> = if delimiter.is_empty() {
        vec![s]
    } else {
        s.split(delimiter).collect()
    };
    let n = fields.len() as i128;
    let at = match i128::from(index) {
        0 => return "",
        i if i > 0 => i - 1,
        i => n + i,
    };
    if (0..n).contains(&at) {
        fields[at as usize]
    } else {
        ""
    }
}

/// Pads to `n` characters by cycling `fill`, or truncates to the first `n` characters. An
/// empty fill leaves a shorter string unchanged.
fn pad(s: &str, n: i64, fill: &str, left: bool) -> Reference {
    let chars: Vec<char> = s.chars().collect();
    let width = n.max(0) as u128;
    if width <= chars.len() as u128 {
        return bounded(chars[..width as usize].iter().collect());
    }
    let fill_chars: Vec<char> = fill.chars().collect();
    if fill_chars.is_empty() {
        return bounded(s.to_owned());
    }
    let missing = width - chars.len() as u128;
    let cycles = missing / fill_chars.len() as u128;
    let partial: String = fill_chars[..(missing % fill_chars.len() as u128) as usize]
        .iter()
        .collect();
    let bytes = cycles * fill.len() as u128 + partial.len() as u128 + s.len() as u128;
    if bytes > MAX_STRING_BYTES {
        return string_overflow();
    }
    let padding = fill.repeat(cycles as usize) + &partial;
    bounded(if left {
        padding + s
    } else {
        s.to_owned() + &padding
    })
}
