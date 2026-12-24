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

//! String scalar functions (`UPPER`, `LOWER`, `LENGTH`, `SUBSTRING`, `CONCAT`, `||`, `LIKE`).

use std::borrow::Cow;
use std::fmt::Write as _;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteFlatView;
use goose_vector::FlatVector;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::Int32Type;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;
use goose_vector::concrete::BooleanBuilder;

use crate::error::FunctionError;
pub use crate::like::CompiledLikeMatcher;
pub use crate::like::LiteralLikeMatcher;
pub(crate) use crate::like::LiteralPattern;
use crate::like::eval_like_pattern;
use crate::like::like_escape;
pub use crate::like::match_literal_like;

pub fn eval_upper_lower(
    arg: &Vector,
    upper: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    crate::kernels::eval_string_upper_lower_with_active(
        arg,
        upper,
        active.and_then(SelectivityVector::bitmap),
    )
    .map_err(FunctionError::from_vector)
}

pub fn eval_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Binary {
        return eval_octet_length(arg, active);
    }
    crate::kernels::eval_string_length_with_active(arg, active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub fn eval_octet_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    crate::kernels::eval_octet_length(arg, active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub(crate) fn eval_ascii(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let text = arg
        .view::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("ASCII expects text"))?;
    Ok(crate::vectorize_1::<Utf8Type, Int32Type, _>(
        text,
        active,
        (),
        |s| goose_vector::Int32(s.chars().next().map_or(0, |c| c as i32)),
    ))
}

pub(crate) fn eval_chr(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let convert = |code: i64| {
        if code == 0 {
            exn::bail!(FunctionError::invalid_sql("null character not permitted"));
        }
        let ch = u32::try_from(code)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| {
                FunctionError::invalid_sql(format!("Invalid Unicode code point: {code}"))
            })?;
        Ok(ch.to_string())
    };
    if let Some(input) = arg.view::<Int32Type>() {
        crate::vectorize_1_fallible::<Int32Type, Utf8Type, _>(input, active, (), |n| {
            convert(n.0.into())
        })
    } else {
        let input = arg
            .view::<Int64Type>()
            .ok_or_else(|| FunctionError::type_mismatch("CHR expects an integer"))?;
        crate::vectorize_1_fallible::<Int64Type, Utf8Type, _>(input, active, (), |n| convert(n.0))
    }
}

fn hex_bytes(
    bytes: &[u8],
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
    let capacity = bytes
        .len()
        .checked_mul(2)
        .filter(|n| u32::try_from(*n).is_ok())
        .ok_or_else(|| FunctionError::overflow("Hex result exceeds string size limit"))?;
    reserve_guarded(out, out.len().saturating_add(capacity), guard)?;
    for &byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    Ok(())
}

pub fn eval_hex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let constant = matches!(arg, Vector::Constant(_));
    let input = if constant { &arg.slice(0, 1) } else { arg };
    let source = input.try_to_flat().map_err(FunctionError::from_vector)?;
    let active = if constant {
        None
    } else {
        active.and_then(SelectivityVector::bitmap)
    };
    let valid = source.nulls();
    let mut result =
        StringViewBuilder::try_with_capacity(input.len()).map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut scratch_guard = goose_vector::eval_memory::EvalScratchGuard::default();
    macro_rules! rows {
        (|$i:ident| $write:expr) => {
            for $i in 0..input.len() {
                if active.is_none_or(|m| m.is_set($i)) && valid.is_none_or(|m| m.is_set($i)) {
                    scratch.clear();
                    $write;
                    result
                        .try_append_str(&scratch)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    result.append_null();
                }
            }
        };
    }
    macro_rules! integer {
        ($($variant:ident),+) => {
            match &source {
                $(FlatVector::$variant { values, .. } => {
                    rows!(|i| {
                        let value = i128::from(values[i]);
                        if value < 0 {
                            write!(&mut scratch, "{:X}", value as i64 as u64).expect("write to String");
                        } else {
                            write!(&mut scratch, "{value:X}").expect("write to String");
                        }
                    });
                })+
                FlatVector::Utf8 { views, buffers, .. } => rows!(|i| hex_bytes(views[i].as_bytes(buffers), &mut scratch, &mut scratch_guard)?),
                FlatVector::Binary { views, buffers, .. } => rows!(|i| hex_bytes(views[i].0.as_bytes(buffers), &mut scratch, &mut scratch_guard)?),
                _ => exn::bail!(FunctionError::type_mismatch("Expected text, binary, or integer")),
            }
        };
    }
    integer!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    let result = Vector::Flat(result.finish());
    Ok(if constant {
        Vector::new_constant(result.get_scalar(0), len)
    } else {
        result
    })
}

pub fn eval_unhex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Binary, len));
    }
    let text = arg
        .view::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("UNHEX expects text"))?;
    let mut bytes = Vec::new();
    if let VectorView::Const { value, .. } = text {
        return if let Some(value) = value {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            Ok(Vector::new_constant(ScalarValue::Binary(bytes), len))
        } else {
            Ok(Vector::new_null(DataType::Binary, len))
        };
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let mut output =
        BinaryViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for row in 0..len {
        if let Some(value) = active
            .is_none_or(|m| m.is_set(row))
            .then(|| text.get(row))
            .flatten()
        {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            output
                .try_append(&bytes)
                .map_err(FunctionError::from_vector)?;
        } else {
            output.append_null();
        }
    }
    Ok(Vector::Flat(output.finish()))
}

/// Return the suffix after skipping Unicode scalar values. A prefix entirely
/// made of ASCII has identical byte and character offsets.
fn skip_chars(text: &str, count: usize) -> &str {
    if count >= text.len() {
        ""
    } else if text.as_bytes()[..count].is_ascii() {
        &text[count..]
    } else {
        text.char_indices()
            .nth(count)
            .map_or("", |(at, _)| &text[at..])
    }
}

fn edge_slice(text: &str, count: i64, left: bool) -> &str {
    let n = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
    let boundary = if left == (count >= 0) {
        text.len() - skip_chars(text, n).len()
    } else if n >= text.len() {
        0
    } else if text.as_bytes()[text.len() - n..].is_ascii() {
        text.len() - n
    } else {
        text.char_indices().rev().nth(n - 1).map_or(0, |(at, _)| at)
    };
    if left {
        &text[..boundary]
    } else {
        &text[boundary..]
    }
}

fn substring_slice(text: &str, offset: i64, length: Option<i64>) -> &str {
    let start = if offset < 0 {
        text.chars().count() as i128 + i128::from(offset)
    } else {
        i128::from(offset) - 1
    };
    // Positions and lengths may independently reach the i64 limits. Use i128
    // for endpoints and clamp to the byte length, an upper bound on characters.
    let clamp = |index: i128| index.clamp(0, text.len() as i128) as usize;
    let Some(length) = length else {
        return skip_chars(text, clamp(start));
    };
    let other = start + i128::from(length);
    let lo = clamp(start.min(other));
    let hi = clamp(start.max(other));
    let tail = skip_chars(text, lo);
    &tail[..tail.len() - skip_chars(tail, hi - lo).len()]
}

fn scalar_i64(v: &ScalarValue) -> exn::Result<i64, FunctionError> {
    match v
        .cast_to(&DataType::Int64)
        .map_err(FunctionError::from_ir)?
    {
        ScalarValue::Int64(n) => Ok(n),
        _ => exn::bail!(FunctionError::type_mismatch("Expected integer")),
    }
}

fn trim_text<'a>(text: &'a str, trim_chars: Option<&str>, func: ScalarFunc) -> &'a str {
    let predicate =
        |ch: char| trim_chars.map_or_else(|| ch.is_whitespace(), |set| set.contains(ch));
    match func {
        ScalarFunc::Ltrim => text.trim_start_matches(predicate),
        ScalarFunc::Rtrim => text.trim_end_matches(predicate),
        _ => text.trim_matches(predicate),
    }
}

fn eval_string_scalar(
    func: ScalarFunc,
    args: &[ScalarValue],
    out: &DataType,
) -> exn::Result<ScalarValue, FunctionError> {
    if func == ScalarFunc::Concat {
        return concat_values(args.iter().filter(|value| !value.is_null()));
    }
    if let (ScalarFunc::ConcatWs, [sep, values @ ..]) = (func, args) {
        if sep.is_null() {
            return Ok(ScalarValue::Null(DataType::Utf8));
        }
        let mut sep_owned = String::new();
        let mut guard = goose_vector::eval_memory::EvalScratchGuard::default();
        let sep_str: &str = match sep {
            ScalarValue::Utf8(s) => s.as_str(),
            other => {
                write_scalar_bounded(other, &mut sep_owned, &mut guard)?;
                sep_owned.as_str()
            }
        };
        let mut result = String::new();
        let mut first = true;
        for value in values {
            if value.is_null() {
                continue;
            }
            if !first {
                push_bounded_guarded(&mut result, sep_str, &mut guard)?;
            }
            match value {
                ScalarValue::Utf8(s) => push_bounded_guarded(&mut result, s, &mut guard)?,
                other => write_scalar_bounded(other, &mut result, &mut guard)?,
            }
            first = false;
        }
        return Ok(ScalarValue::Utf8(result));
    }
    if args.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(out.clone()));
    }
    match (func, args) {
        (ScalarFunc::ConcatStrict, [_, _]) => concat_values(args),
        (ScalarFunc::Substring, [ScalarValue::Utf8(s), start, ..])
            if args.len() == 2 || args.len() == 3 =>
        {
            let offset = scalar_i64(start)?;
            let length = args.get(2).map(scalar_i64).transpose()?;
            Ok(ScalarValue::Utf8(
                substring_slice(s, offset, length).to_owned(),
            ))
        }
        (ScalarFunc::Like, [ScalarValue::Utf8(s), ScalarValue::Utf8(pattern), ..]) => {
            let esc = match args.get(2) {
                Some(ScalarValue::Utf8(e)) => like_escape(e)?,
                None => None,
                _ => exn::bail!(FunctionError::type_mismatch("LIKE ESCAPE expects a string")),
            };
            Ok(ScalarValue::Boolean(eval_like_pattern(s, pattern, esc)?))
        }
        (
            ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim,
            [ScalarValue::Utf8(s), tail @ ..],
        ) => {
            let trim_chars = tail.first().and_then(|v| match v {
                ScalarValue::Utf8(s) => Some(s.as_str()),
                _ => None,
            });
            Ok(ScalarValue::Utf8(trim_text(s, trim_chars, func).to_owned()))
        }
        (ScalarFunc::StartsWith, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.starts_with(search)))
        }
        (ScalarFunc::EndsWith, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.ends_with(search)))
        }
        (ScalarFunc::Contains, [ScalarValue::Utf8(s), ScalarValue::Utf8(search)]) => {
            Ok(ScalarValue::Boolean(s.contains(search)))
        }
        _ => exn::bail!(FunctionError::invalid_sql(format!(
            "Invalid arguments for {func}"
        ))),
    }
}

// Negative indices count the same non-overlapping fields as positive ones.
// Only a single-character separator is guaranteed to split identically backwards.
fn split_part<'a>(s: &'a str, delim: &str, index: i64) -> &'a str {
    if delim.is_empty() {
        return if matches!(index, -1 | 1) { s } else { "" };
    }
    let Ok(n) = usize::try_from(index.unsigned_abs()) else {
        return "";
    };
    if n == 0 {
        return "";
    }
    if delim.len() == 1 {
        let sep = char::from(delim.as_bytes()[0]);
        return if index < 0 {
            s.rsplit(sep).nth(n - 1)
        } else {
            s.split(sep).nth(n - 1)
        }
        .unwrap_or("");
    }
    let mut parts = s.split(delim);
    if index < 0 {
        let Some(idx) = parts.clone().count().checked_sub(n) else {
            return "";
        };
        parts.nth(idx).unwrap_or("")
    } else {
        parts.nth(n - 1).unwrap_or("")
    }
}

const SWAR_LO: u64 = 0x0101_0101_0101_0101;
const SWAR_7F: u64 = 0x7f7f_7f7f_7f7f_7f7f;

/// Exact per-byte zero test with zero cross-byte borrow/carry propagation:
/// returns `0x80` in each byte lane that equals `0x00`, and `0x00` in every other lane.
#[inline]
fn swar_zero_bytes(w: u64) -> u64 {
    !(((w & SWAR_7F).wrapping_add(SWAR_7F)) | w | SWAR_7F)
}

/// Portable 64-bit word-at-a-time single-byte search (8 bytes per step, zero arch gates).
#[inline]
pub(crate) fn find_byte_swar(haystack: &[u8], needle: u8) -> Option<usize> {
    let len = haystack.len();
    let splat = u64::from(needle).wrapping_mul(SWAR_LO);
    let mut i = 0;
    while i + 8 <= len {
        let word = u64::from_le_bytes(haystack[i..i + 8].try_into().unwrap());
        let m = swar_zero_bytes(word ^ splat);
        if m != 0 {
            return Some(i + (m.trailing_zeros() as usize >> 3));
        }
        i += 8;
    }
    while i < len {
        if haystack[i] == needle {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Portable 64-bit dual-byte SWAR substring search matching the first and last byte of
/// `needle` simultaneously across 8 candidate offsets per iteration, verifying the full
/// needle only on candidate hits.
#[inline]
pub(crate) fn find_literal_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    let nlen = needle.len();
    if nlen == 0 {
        return Some(0);
    }
    if nlen > haystack.len() {
        return None;
    }
    if nlen == 1 {
        return find_byte_swar(haystack, needle[0]);
    }
    let first_b = needle[0];
    let last_b = needle[nlen - 1];
    let span = nlen - 1;
    let limit = haystack.len() - span;
    let splat_first = u64::from(first_b).wrapping_mul(SWAR_LO);
    let splat_last = u64::from(last_b).wrapping_mul(SWAR_LO);

    let mut i = 0;
    while i + 8 <= limit {
        let w0 = u64::from_le_bytes(haystack[i..i + 8].try_into().unwrap()) ^ splat_first;
        let w1 =
            u64::from_le_bytes(haystack[i + span..i + span + 8].try_into().unwrap()) ^ splat_last;
        let mut m = swar_zero_bytes(w0) & swar_zero_bytes(w1);
        while m != 0 {
            let bit = m.trailing_zeros() as usize;
            let pos = i + (bit >> 3);
            if &haystack[pos..pos + nlen] == needle {
                return Some(pos);
            }
            m &= m - 1;
        }
        i += 8;
    }
    while i < limit {
        if haystack[i] == first_b
            && haystack[i + span] == last_b
            && &haystack[i..i + nlen] == needle
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Fast portable substring search over UTF-8 strings (every nonempty UTF-8 byte match
/// starts on a valid UTF-8 codepoint boundary).
#[inline]
pub(crate) fn find_literal(text: &str, needle: &str) -> Option<usize> {
    find_literal_bytes(text.as_bytes(), needle.as_bytes())
}

fn replace_into<'a>(
    s: &'a str,
    from: &str,
    to: &str,
    out: &'a mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<&'a str, FunctionError> {
    if from.is_empty() {
        return Ok(s);
    }
    // Overflow is recoverable in TRY. Establish the complete result length
    // before a large, but still legal, prefix can exhaust the query pool.
    let matches = s.matches(from).count();
    let needed = matches
        .checked_mul(from.len())
        .and_then(|removed| s.len().checked_sub(removed))
        .and_then(|rest| rest.checked_add(matches.checked_mul(to.len())?))
        .filter(|&bytes| bytes <= MAX_STRING_BYTES)
        .ok_or_else(string_overflow)?;
    if matches == 0 {
        return Ok(s);
    }
    reserve_guarded(out, needed, guard)?;
    let mut end = 0;
    for (at, _) in s.match_indices(from) {
        out.push_str(&s[end..at]);
        out.push_str(to);
        end = at + from.len();
    }
    out.push_str(&s[end..]);
    Ok(out)
}

// Grow in powers of two so large repeats need logarithmically many copies.
fn append_repeated(
    out: &mut String,
    text: &str,
    count: usize,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    if count == 0 || text.is_empty() {
        return Ok(());
    }
    let start = out.len();
    let size = text
        .len()
        .checked_mul(count)
        .filter(|&n| n <= MAX_STRING_BYTES - start)
        .ok_or_else(string_overflow)?;
    reserve_guarded(out, start.saturating_add(size), guard)?;
    out.push_str(text);
    while out.len() - start < size {
        let copied = out.len() - start;
        out.extend_from_within(start..start + copied.min(size - copied));
    }
    Ok(())
}

struct Transform<'a> {
    len: usize,
    input: VectorView<'a, Utf8Type>,
    active: Option<&'a SelectivityVector>,
    constant: bool,
}

impl Transform<'_> {
    // Dispatch once per batch. A transform may return an input slice or build
    // its result in the scratch string reused across rows.
    fn map(
        &self,
        apply: impl for<'s> Fn(
            usize,
            &'s str,
            &'s mut String,
            &mut goose_vector::eval_memory::EvalScratchGuard,
        ) -> exn::Result<Option<&'s str>, FunctionError>,
    ) -> exn::Result<Vector, FunctionError> {
        let len = self.len;
        let mut scratch = String::new();
        let mut scratch_guard = goose_vector::eval_memory::EvalScratchGuard::default();
        if self.constant {
            let value = match apply(
                0,
                self.input.get(0).unwrap(),
                &mut scratch,
                &mut scratch_guard,
            )? {
                Some(s) => {
                    if s.len() > goose_vector::vector::StringView::INLINE_MAX {
                        goose_vector::eval_memory::try_reserve_eval_bytes(s.len())
                            .map_err(FunctionError::from_vector)?;
                    }
                    ScalarValue::Utf8(s.to_owned())
                }
                None => ScalarValue::Null(DataType::Utf8),
            };
            return Vector::new_constant(value, len)
                .with_active_rows(self.active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector);
        }
        let mut out =
            StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
        for row in 0..len {
            scratch.clear();
            if self.active.is_none_or(|m| m.is_selected(row))
                && let Some(s) = self.input.get(row)
                && let Some(value) = apply(row, s, &mut scratch, &mut scratch_guard)?
            {
                out.try_append_str(value)
                    .map_err(FunctionError::from_vector)?;
            } else {
                out.append_null();
            }
        }
        Ok(Vector::Flat(out.finish()))
    }
}

fn eval_transform(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    use ScalarFunc::*;
    if len == 0
        || active.is_some_and(SelectivityVector::is_empty_selection)
        || args.iter().any(|v| {
            v.data_type() == DataType::Null
                || matches!(v, Vector::Constant(c) if c.value().is_null())
        })
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    fn text(v: &Vector) -> Result<VectorView<'_, Utf8Type>, FunctionError> {
        v.view::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("Expected text"))
    }
    let constant = args.iter().all(|v| matches!(v, Vector::Constant(_)));
    fn cast_number<'a>(
        v: &'a Vector,
        constant: bool,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Cow<'a, Vector>, FunctionError> {
        let cow = if v.data_type() != DataType::Int64 {
            Cow::Owned(
                crate::cast_vector_with_active(
                    v,
                    if constant {
                        None
                    } else {
                        active.and_then(SelectivityVector::bitmap)
                    },
                    &DataType::Int64,
                    false,
                )
                .map_err(FunctionError::from_vector)?,
            )
        } else {
            Cow::Borrowed(v)
        };
        if cow.view::<Int64Type>().is_none() {
            exn::bail!(FunctionError::type_mismatch("Expected integer"));
        }
        Ok(cow)
    }
    let batch = Transform {
        len,
        input: text(args[0])?,
        active,
        constant,
    };
    match func {
        Left | Right => {
            let count_vec = cast_number(args[1], constant, active)?;
            let count = count_vec.view::<Int64Type>().expect("checked Int64");
            batch.map(|row, s, _, _| Ok(count.get(row).map(|n| edge_slice(s, n.0, func == Left))))
        }
        SplitPart => {
            let delimiter = text(args[1])?;
            let index_vec = cast_number(args[2], constant, active)?;
            let index = index_vec.view::<Int64Type>().expect("checked Int64");
            batch.map(|row, s, _, _| {
                Ok(delimiter
                    .get(row)
                    .zip(index.get(row))
                    .map(|(d, i)| split_part(s, d, i.0)))
            })
        }
        Replace => {
            let from = text(args[1])?;
            let to = text(args[2])?;
            batch.map(|row, s, scratch, guard| {
                from.get(row)
                    .zip(to.get(row))
                    .map(|(f, t)| replace_into(s, f, t, scratch, guard))
                    .transpose()
            })
        }
        Lpad | Rpad => {
            let count_vec = cast_number(args[1], constant, active)?;
            let count = count_vec.view::<Int64Type>().expect("checked Int64");
            let pad = args.get(2).map(|v| text(v)).transpose()?;
            batch.map(|row, s, scratch, guard| {
                let pad = pad.as_ref().map_or(Some(" "), |v| v.get(row));
                let Some((n, pad)) = count.get(row).zip(pad) else {
                    return Ok(None);
                };
                let len = usize::try_from(n.0.max(0)).map_err(|_| string_overflow())?;
                Ok(Some(pad_to(s, len, pad, func == Lpad, scratch, guard)?))
            })
        }
        Repeat => {
            let count_vec = cast_number(args[1], constant, active)?;
            let count = count_vec.view::<Int64Type>().expect("checked Int64");
            batch.map(|row, s, scratch, guard| {
                let Some(n) = count.get(row) else {
                    return Ok(None);
                };
                append_repeated(
                    scratch,
                    s,
                    usize::try_from(n.0.max(0)).map_err(|_| string_overflow())?,
                    guard,
                )?;
                Ok(Some(scratch))
            })
        }
        Reverse => batch.map(|_, s, scratch, guard| {
            reserve_guarded(scratch, s.len(), guard)?;
            scratch.extend(s.chars().rev());
            Ok(Some(scratch))
        }),
        _ => unreachable!("text transformation"),
    }
}

pub(crate) fn valid_rows(
    nulls: Option<&Bitmap>,
    active: Option<&SelectivityVector>,
) -> Option<Bitmap> {
    goose_vector::bitmap::combine_nulls(nulls, active.and_then(SelectivityVector::bitmap))
}

// Storage predicates consume the flat hit bitmap directly. A NULL or
// unselected row must have both its hit bit and its validity bit cleared.
pub(crate) fn match_text(
    input: VectorView<'_, Utf8Type>,
    active: Option<&SelectivityVector>,
    mut matcher: impl FnMut(&str) -> exn::Result<bool, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    let len = input.len();
    if let VectorView::Const { value, .. } = input {
        let mut nulls = active.and_then(SelectivityVector::bitmap).cloned();
        let hit = match value {
            Some(text) => {
                len > 0 && active.is_none_or(|a| !a.is_empty_selection()) && matcher(text)?
            }
            None => {
                nulls = Some(Bitmap::new_all_unset(len));
                false
            }
        };
        let values = if hit {
            nulls.clone().unwrap_or_else(|| Bitmap::new_all_set(len))
        } else {
            Bitmap::new_all_unset(len)
        };
        return Ok(Vector::Flat(FlatVector::Boolean { values, nulls, len }));
    }
    if let VectorView::Flat(flat) = input {
        let nulls = valid_rows(flat.nulls, active);
        let mut bits = MutableBitmap::new_all_unset(len);
        let evaluate = |row: usize| -> exn::Result<(), FunctionError> {
            if matcher(flat.views[row].as_str(flat.buffers))? {
                bits.set(row);
            }
            Ok(())
        };
        if let Some(valid) = &nulls {
            valid.iter_set_bits().try_for_each(evaluate)?;
        } else {
            (0..len).try_for_each(evaluate)?;
        }
        return Ok(Vector::Flat(FlatVector::Boolean {
            values: bits.freeze(),
            nulls,
            len,
        }));
    }
    let mut out = BooleanBuilder::with_capacity(len);
    let dictionary = match input {
        VectorView::Dictionary {
            values,
            indices,
            nulls,
        } if values.len() < len => Some((values, indices, nulls)),
        _ => None,
    };
    if let Some((values, indices, nulls)) = dictionary {
        // Evaluate only referenced codes on active rows, retaining lazy error semantics.
        let mut cache = vec![None; values.len()];
        for (row, &code) in indices.iter().enumerate() {
            if active.is_some_and(|a| !a.is_selected(row)) || nulls.is_some_and(|m| !m.is_set(row))
            {
                out.append_null();
            } else {
                let entry = &mut cache[code as usize];
                if entry.is_none() {
                    *entry = Some(values.get(code as usize).map(&mut matcher).transpose()?);
                }
                out.append_option(entry.expect("evaluated code"));
            }
        }
    } else {
        for row in 0..len {
            out.append_option(if active.is_none_or(|a| a.is_selected(row)) {
                input.get(row).map(&mut matcher).transpose()?
            } else {
                None
            });
        }
    }
    Ok(Vector::Flat(out.finish()))
}

fn eval_typed_text(
    func: ScalarFunc,
    inputs: &[VectorView<'_, Utf8Type>],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if let [
        input,
        VectorView::Const {
            value: Some(needle),
            ..
        },
    ] = inputs
    {
        let literal = match func {
            ScalarFunc::StartsWith => Some(LiteralPattern::Prefix(needle)),
            ScalarFunc::EndsWith => Some(LiteralPattern::Suffix(needle)),
            ScalarFunc::Contains => Some(LiteralPattern::Contains(needle)),
            _ => None,
        };
        if let Some(literal) = literal {
            return literal.eval(*input, active);
        }
    }
    if func == ScalarFunc::Like
        && let [
            input,
            VectorView::Const {
                value: Some(pattern),
                ..
            },
            rest @ ..,
        ] = inputs
    {
        match rest {
            [] => return match_literal_like(*input, pattern, false, active),
            [
                VectorView::Const {
                    value: Some(escape),
                    ..
                },
            ] => {
                return crate::like::match_escaped_like(*input, pattern, escape, active);
            }
            _ => {}
        }
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let in_scope = |row| active.is_none_or(|a| a.is_set(row));
    match func {
        ScalarFunc::StartsWith | ScalarFunc::EndsWith | ScalarFunc::Contains | ScalarFunc::Like => {
            let mut out = BooleanBuilder::with_capacity(len);
            for row in 0..len {
                let values_at_row = if in_scope(row) {
                    inputs[0].get(row).zip(inputs[1].get(row))
                } else {
                    None
                };
                let result = match values_at_row {
                    Some((text, search)) => match func {
                        ScalarFunc::StartsWith => {
                            Some(text.as_bytes().starts_with(search.as_bytes()))
                        }
                        ScalarFunc::EndsWith => Some(text.as_bytes().ends_with(search.as_bytes())),
                        ScalarFunc::Contains => Some(text.contains(search)),
                        ScalarFunc::Like => match inputs.get(2) {
                            Some(escape) => escape
                                .get(row)
                                .map(|e| eval_like_pattern(text, search, like_escape(e)?))
                                .transpose()?,
                            None => Some(eval_like_pattern(text, search, None)?),
                        },
                        _ => unreachable!("boolean text function"),
                    },
                    None => None,
                };
                out.append_option(result);
            }
            Ok(Vector::Flat(out.finish()))
        }
        ScalarFunc::Concat | ScalarFunc::ConcatStrict => {
            let mut output =
                StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
            let mut scratch = String::new();
            let mut scratch_guard = goose_vector::eval_memory::EvalScratchGuard::default();
            for row in 0..len {
                if !in_scope(row) {
                    output.append_null();
                    continue;
                }
                scratch.clear();
                let (left, right) = (inputs[0].get(row), inputs[1].get(row));
                if func == ScalarFunc::ConcatStrict && (left.is_none() || right.is_none()) {
                    output.append_null();
                    continue;
                }
                let (left, right) = (left.unwrap_or_default(), right.unwrap_or_default());
                let bytes = left.len().saturating_add(right.len());
                if bytes > MAX_STRING_BYTES {
                    exn::bail!(string_overflow());
                }
                reserve_guarded(&mut scratch, bytes, &mut scratch_guard)?;
                scratch.push_str(left);
                scratch.push_str(right);
                output
                    .try_append_str(&scratch)
                    .map_err(FunctionError::from_vector)?;
            }
            Ok(Vector::Flat(output.finish()))
        }
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => {
            let mut output =
                StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
            for row in 0..len {
                if !in_scope(row) {
                    output.append_null();
                    continue;
                }
                let text = inputs[0].get(row);
                let trim = inputs.get(1).map(|chars| chars.get(row));
                if let (Some(text), None | Some(Some(_))) = (text, trim) {
                    output
                        .try_append_str(trim_text(text, trim.flatten(), func))
                        .map_err(FunctionError::from_vector)?;
                } else {
                    output.append_null();
                }
            }
            Ok(Vector::Flat(output.finish()))
        }
        _ => unreachable!("typed text function"),
    }
}

fn eval_substring(
    text: VectorView<'_, Utf8Type>,
    start: VectorView<'_, Int64Type>,
    length: Option<VectorView<'_, Int64Type>>,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let mut out =
        StringViewBuilder::try_with_capacity(text.len()).map_err(FunctionError::from_vector)?;
    for row in 0..text.len() {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        let length = length.map(|v| v.get(row));
        if let (Some(text), Some(start), None | Some(Some(_))) =
            (text.get(row), start.get(row), length)
        {
            out.try_append_str(substring_slice(
                text,
                start.0,
                length.flatten().map(|n| n.0),
            ))
            .map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(out.finish()))
}

pub fn eval_generic_string_func(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if matches!(
        func,
        ScalarFunc::Left
            | ScalarFunc::Right
            | ScalarFunc::Lpad
            | ScalarFunc::Rpad
            | ScalarFunc::Repeat
            | ScalarFunc::Reverse
            | ScalarFunc::SplitPart
            | ScalarFunc::Replace
    ) {
        return eval_transform(func, args, active, len);
    }
    if func == ScalarFunc::Strpos {
        if args.iter().any(|v| v.data_type() == DataType::Null) {
            return Ok(Vector::new_null(DataType::Int64, len));
        }
        fn text(v: &Vector) -> Result<VectorView<'_, Utf8Type>, FunctionError> {
            v.view::<Utf8Type>()
                .ok_or_else(|| FunctionError::type_mismatch("Expected text"))
        }
        return Ok(crate::vectorize::vectorize_2::<
            Utf8Type,
            Utf8Type,
            Int64Type,
            _,
        >(
            text(args[0])?,
            text(args[1])?,
            active,
            (),
            |s, search| {
                goose_vector::Int64(
                    find_literal(s, search).map_or(0, |at| s[..at].chars().count() as i64 + 1),
                )
            },
        ));
    }
    if func == ScalarFunc::Substring
        && (2..=3).contains(&args.len())
        && args.iter().any(|arg| !matches!(arg, Vector::Constant(_)))
    {
        let length = match args.get(2) {
            Some(arg) => arg.view::<Int64Type>().map(Some),
            None => Some(None),
        };
        if let (Some(text), Some(start), Some(length)) = (
            args[0].view::<Utf8Type>(),
            args[1].view::<Int64Type>(),
            length,
        ) {
            return eval_substring(text, start, length, active);
        }
    }
    let typed_arity = match func {
        ScalarFunc::StartsWith
        | ScalarFunc::EndsWith
        | ScalarFunc::Contains
        | ScalarFunc::ConcatStrict => args.len() == 2,
        ScalarFunc::Like => (2..=3).contains(&args.len()),
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => (1..=2).contains(&args.len()),
        ScalarFunc::Concat | ScalarFunc::ConcatWs => true,
        _ => false,
    };
    // Keep broadcasts borrowed, including all-constant and dictionary calls.
    if matches!(
        func,
        ScalarFunc::Concat | ScalarFunc::ConcatWs | ScalarFunc::ConcatStrict
    ) && (args.len() != 2
        || func == ScalarFunc::ConcatWs
        || args.iter().any(|arg| !matches!(arg, Vector::Flat(_))))
    {
        return eval_mixed_concat(func, args, active, len);
    }
    if typed_arity && args.iter().any(|arg| !matches!(arg, Vector::Constant(_))) {
        let inputs: Option<Vec<_>> = args
            .iter()
            .map(|arg| {
                if arg.data_type() == DataType::Null {
                    Some(VectorView::Const {
                        value: None,
                        len,
                        meta: (),
                    })
                } else {
                    arg.view::<Utf8Type>()
                }
            })
            .collect();
        if let Some(inputs) = inputs {
            return eval_typed_text(func, &inputs, active, len);
        }
    }
    if matches!(
        func,
        ScalarFunc::Concat | ScalarFunc::ConcatStrict | ScalarFunc::ConcatWs
    ) && args.iter().any(|arg| !matches!(arg, Vector::Constant(_)))
    {
        return eval_mixed_concat(func, args, active, len);
    }
    crate::vectorize::eval_masked_scalar(args, active, out_type, len, |row| {
        eval_string_scalar(func, row, out_type)
    })
}

struct BoundedWriter<'a> {
    out: &'a mut String,
    guard: &'a mut goose_vector::eval_memory::EvalScratchGuard,
    error: Option<exn::Exn<FunctionError>>,
}

impl std::fmt::Write for BoundedWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if self.error.is_some() {
            return Err(std::fmt::Error);
        }
        if let Err(err) = push_bounded_guarded(self.out, s, self.guard) {
            self.error = Some(err);
            return Err(std::fmt::Error);
        }
        Ok(())
    }
}

fn push_binary_hex_bounded(
    bytes: &[u8],
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    // Matches `ScalarValue::Binary` Display (`\x` prefix + 2 lowercase hex chars per byte).
    let hex_len = bytes
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(2))
        .ok_or_else(string_overflow)?;
    let needed = out.len().saturating_add(hex_len);
    if needed > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    reserve_guarded(out, needed, guard)?;
    out.push_str("\\x");
    for &byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    Ok(())
}

fn write_scalar_bounded(
    val: &ScalarValue,
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    use std::fmt::Write;
    if let ScalarValue::Binary(bytes) = val {
        return push_binary_hex_bounded(bytes, out, guard);
    }
    let mut writer = BoundedWriter {
        out,
        guard,
        error: None,
    };
    if write!(&mut writer, "{val}").is_err() {
        return Err(writer.error.unwrap_or_else(|| string_overflow().into()));
    }
    Ok(())
}

fn concat_arg_len(row: goose_vector::DecodedRow<'_>) -> usize {
    struct Counter(usize);
    impl std::fmt::Write for Counter {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 = self.0.saturating_add(text.len());
            Ok(())
        }
    }
    let binary = |n: usize| n.saturating_mul(2).saturating_add(2);
    let owned;
    let value = match row {
        goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i) => {
            return views[i].len as usize;
        }
        goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i) => {
            return binary(views[i].0.len as usize);
        }
        goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i) => {
            let mut count = Counter(0);
            goose_ir::variant::json::write_variant_json_to(
                slices[i].as_variant(arena.as_slice()),
                &mut count,
            )
            .expect("infallible length counter");
            return count.0;
        }
        goose_vector::DecodedRow::Constant(v) => v,
        goose_vector::DecodedRow::Flat(flat, i) => {
            owned = flat.get_scalar(i);
            &owned
        }
    };
    match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => binary(b.len()),
        _ => {
            let mut count = Counter(0);
            write!(&mut count, "{value}").expect("infallible length counter");
            count.0
        }
    }
}

fn eval_mixed_concat(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let constant = args.iter().all(|arg| matches!(arg, Vector::Constant(_)));
    let mut output = StringViewBuilder::try_with_capacity(if constant { 0 } else { len })
        .map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut scratch_guard = goose_vector::eval_memory::EvalScratchGuard::default();
    let write_arg = |item: goose_vector::DecodedRow<'_>,
                     scratch: &mut String,
                     guard: &mut goose_vector::eval_memory::EvalScratchGuard|
     -> exn::Result<(), FunctionError> {
        match item {
            goose_vector::DecodedRow::Constant(sv) => match sv {
                ScalarValue::Utf8(s) => push_bounded_guarded(scratch, s, guard)?,
                ScalarValue::Binary(b) => push_binary_hex_bounded(b, scratch, guard)?,
                other => write_scalar_bounded(other, scratch, guard)?,
            },
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i) => {
                push_bounded_guarded(scratch, views[i].as_str(buffers), guard)?
            }
            goose_vector::DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, i) => {
                push_binary_hex_bounded(views[i].0.as_bytes(buffers), scratch, guard)?
            }
            goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i) => {
                let mut writer = BoundedWriter {
                    out: scratch,
                    guard,
                    error: None,
                };
                if goose_ir::variant::json::write_variant_json_to(
                    slices[i].as_variant(arena.as_slice()),
                    &mut writer,
                )
                .is_err()
                {
                    return Err(writer.error.unwrap_or_else(|| string_overflow().into()));
                }
            }
            goose_vector::DecodedRow::Flat(flat, i) => {
                write_scalar_bounded(&flat.get_scalar(i), scratch, guard)?
            }
        }
        Ok(())
    };
    let ws = func == ScalarFunc::ConcatWs;
    let values = &args[usize::from(ws)..];
    let rows = if constant { 1 } else { len };
    for row in 0..rows {
        if !constant && active.is_some_and(|m| !m.is_selected(row)) {
            output.append_null();
            continue;
        }
        let separator = if ws { args[0].decoded_row(row) } else { None };
        if (ws && separator.is_none())
            || (func == ScalarFunc::ConcatStrict && values.iter().any(|v| v.is_null(row)))
        {
            if constant {
                return Ok(Vector::new_null(DataType::Utf8, len));
            }
            output.append_null();
            continue;
        }
        let items = || values.iter().filter_map(|v| v.decoded_row(row));
        // Check the complete row before admitting scratch. TRY must see a
        // recoverable overflow even if the first item alone exceeds the pool.
        let sep_len = separator.map_or(0, concat_arg_len);
        let mut needed = 0usize;
        for (index, item) in items().enumerate() {
            if index != 0 {
                needed = needed.saturating_add(sep_len);
            }
            needed = needed.saturating_add(concat_arg_len(item));
            if needed > MAX_STRING_BYTES {
                exn::bail!(string_overflow());
            }
        }
        scratch.clear();
        reserve_guarded(&mut scratch, needed, &mut scratch_guard)?;
        for (index, item) in items().enumerate() {
            if index != 0
                && let Some(sep) = separator
            {
                write_arg(sep, &mut scratch, &mut scratch_guard)?;
            }
            write_arg(item, &mut scratch, &mut scratch_guard)?;
        }
        if constant {
            scratch_guard.transfer_to_scope();
            return Vector::new_constant(ScalarValue::Utf8(scratch), len)
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector);
        }
        output
            .try_append_str(&scratch)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(output.finish()))
}

pub(crate) use crate::MAX_STRING_BYTES;

fn concat_values<'a>(
    values: impl IntoIterator<Item = &'a ScalarValue>,
) -> exn::Result<ScalarValue, FunctionError> {
    use std::fmt::Write;
    let mut out = BoundedString(String::new());
    for value in values {
        write!(&mut out, "{value}").map_err(|_| string_overflow())?;
    }
    Ok(ScalarValue::Utf8(out.0))
}

struct BoundedString(String);

impl std::fmt::Write for BoundedString {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        push_bounded(&mut self.0, text).map_err(|_| std::fmt::Error)
    }
}

pub(crate) fn string_overflow() -> FunctionError {
    FunctionError::overflow("String result exceeds 16 MiB")
}

pub(crate) fn push_bounded(out: &mut String, s: &str) -> exn::Result<(), FunctionError> {
    if out.len().saturating_add(s.len()) > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    out.try_reserve(s.len())
        .map_err(|_| FunctionError::overflow("Could not reserve string result"))?;
    out.push_str(s);
    Ok(())
}

fn reserve_guarded(
    out: &mut String,
    needed: usize,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    if needed <= out.capacity() {
        return Ok(());
    }
    let cap_limit = MAX_STRING_BYTES.max(needed);
    let target = out.capacity().saturating_mul(2).max(needed).min(cap_limit);
    let chosen = if guard.try_reserve_total(target).is_ok() {
        target
    } else {
        guard
            .try_reserve_total(needed)
            .map_err(FunctionError::from_vector)?;
        needed
    };
    out.try_reserve_exact(chosen.saturating_sub(out.len()))
        .map_err(|_| string_overflow())?;
    let actual_cap = out.capacity();
    if actual_cap > chosen {
        let _ = guard.try_reserve_total(actual_cap);
    }
    Ok(())
}

pub(crate) fn push_bounded_guarded(
    out: &mut String,
    s: &str,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let needed = out.len().saturating_add(s.len());
    if needed > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    reserve_guarded(out, needed, guard)?;
    out.push_str(s);
    Ok(())
}

fn pad_to<'a>(
    s: &'a str,
    length: usize,
    pad: &str,
    left: bool,
    out: &'a mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<&'a str, FunctionError> {
    let actual = s.chars().count();
    if actual >= length || pad.is_empty() {
        let end = if actual > length {
            s.len() - skip_chars(s, length).len()
        } else {
            s.len()
        };
        if end > MAX_STRING_BYTES {
            exn::bail!(string_overflow());
        }
        return Ok(&s[..end]);
    }
    let missing = length - actual;
    let pad_count = pad.chars().count();
    let repeats = missing / pad_count;
    let remainder = pad.len() - skip_chars(pad, missing % pad_count).len();
    let bytes = repeats
        .checked_mul(pad.len())
        .and_then(|n| n.checked_add(remainder))
        .and_then(|n| n.checked_add(s.len()))
        .filter(|&n| n <= MAX_STRING_BYTES)
        .ok_or_else(string_overflow)?;
    reserve_guarded(out, bytes, guard)?;
    if !left {
        out.push_str(s);
    }
    append_repeated(out, pad, repeats, guard)?;
    out.push_str(&pad[..remainder]);
    if left {
        out.push_str(s);
    }
    Ok(out)
}
