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

mod concat;
mod like;
mod regex;
mod transform;

pub(crate) use concat::eval_hex;
use concat::eval_mixed_concat;
pub(crate) use concat::eval_unhex;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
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
use goose_vector::eval_memory::EvalScratchGuard;
pub use like::CompiledLikeMatcher;
pub use like::LiteralLikeMatcher;
pub(crate) use like::LiteralPattern;
use like::eval_like_pattern;
use like::like_escape;
use like::match_escaped_like;
pub use like::match_literal_like;
pub use regex::CompiledRegexMatcher;
pub(crate) use regex::eval_regex;
pub(crate) use regex::literal_regex;
pub use regex::regex_matches_each;
use transform::eval_substring;
use transform::eval_transform;
use transform::slice_flat_utf8_views;
use transform::subslice_range;
use transform::substring_slice;
use transform::trim_text;

use crate::MAX_STRING_BYTES;
use crate::error::FunctionError;
use crate::kernels::reserve_string_scratch;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_2;

pub(crate) fn eval_upper_lower(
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

pub(crate) fn eval_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Binary {
        return eval_octet_length(arg, active);
    }
    crate::kernels::eval_string_length_with_active(arg, active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

pub(crate) fn eval_octet_length(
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
    Ok(vectorize_1::<Utf8Type, Int32Type, _>(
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
        vectorize_1_fallible::<Int32Type, Utf8Type, _>(input, active, (), |n| convert(n.0.into()))
    } else {
        let input = arg
            .view::<Int64Type>()
            .ok_or_else(|| FunctionError::type_mismatch("CHR expects an integer"))?;
        vectorize_1_fallible::<Int64Type, Utf8Type, _>(input, active, (), |n| convert(n.0))
    }
}

pub(crate) fn reserve_guarded(
    out: &mut String,
    needed: usize,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    reserve_string_scratch(out, needed, guard).map_err(FunctionError::from_vector)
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

fn eval_string_scalar(
    func: ScalarFunc,
    args: &[ScalarValue],
    out: &DataType,
) -> exn::Result<ScalarValue, FunctionError> {
    if args.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(out.clone()));
    }
    match (func, args) {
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
        return Ok(Vector::Flat(FlatVector::Boolean { values, nulls }));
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
                return match_escaped_like(*input, pattern, escape, active);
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
            let mut slices: Vec<&str> = Vec::with_capacity(inputs.len());
            let strict = func == ScalarFunc::ConcatStrict;
            for row in 0..len {
                if !in_scope(row) {
                    output.append_null();
                    continue;
                }
                slices.clear();
                let mut total_bytes = 0usize;
                let mut row_is_null = false;
                for input in inputs {
                    match input.get(row) {
                        Some(part) => {
                            total_bytes = total_bytes.saturating_add(part.len());
                            if total_bytes > MAX_STRING_BYTES {
                                exn::bail!(string_overflow());
                            }
                            if !part.is_empty() {
                                slices.push(part);
                            }
                        }
                        None if strict => {
                            row_is_null = true;
                            break;
                        }
                        None => {}
                    }
                }
                if row_is_null {
                    output.append_null();
                } else {
                    output
                        .try_append_concat_slices(&slices, total_bytes)
                        .map_err(FunctionError::from_vector)?;
                }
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

pub(crate) fn eval_generic_string_func(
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
            | ScalarFunc::Translate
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
        let haystack_ascii = match args[0] {
            Vector::Flat(FlatVector::Utf8 { is_ascii, .. }) => *is_ascii,
            Vector::Dictionary(d) => {
                matches!(d.values.as_ref(), FlatVector::Utf8 { is_ascii: true, .. })
            }
            Vector::Constant(c) => matches!(c.value(), ScalarValue::Utf8(s) if s.is_ascii()),
            _ => false,
        };
        return Ok(vectorize_2::<Utf8Type, Utf8Type, Int64Type, _>(
            text(args[0])?,
            text(args[1])?,
            active,
            (),
            |s, search| {
                goose_vector::Int64(find_literal(s, search).map_or(0, |at| {
                    if haystack_ascii {
                        at as i64 + 1
                    } else {
                        s[..at].chars().count() as i64 + 1
                    }
                }))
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
            return eval_substring(args[0], text, start, length, active);
        }
    }
    if matches!(
        func,
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim
    ) && (1..=2).contains(&args.len())
        && let Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        }) = args[0]
    {
        let trim_view = match args.get(1) {
            None => Some(None),
            Some(arg) if arg.data_type() == DataType::Null => Some(Some(VectorView::Const {
                value: None,
                len,
                meta: (),
            })),
            Some(arg) => arg.view::<Utf8Type>().map(Some),
        };
        if let Some(trim_view) = trim_view {
            return slice_flat_utf8_views(
                views.as_slice(),
                buffers,
                nulls.as_ref(),
                *is_ascii,
                active,
                |row, _, bytes| {
                    let trim_chars = match trim_view {
                        Some(v) => Some(v.get(row)?),
                        None => None,
                    };
                    let s =
                        std::str::from_utf8(bytes).expect("StringView bytes must be valid UTF-8");
                    Some(subslice_range(s, trim_text(s, trim_chars, func)))
                },
            );
        }
    }
    let typed_arity = match func {
        ScalarFunc::StartsWith | ScalarFunc::EndsWith | ScalarFunc::Contains => args.len() == 2,
        ScalarFunc::ConcatStrict => args.len() >= 2,
        ScalarFunc::Like => (2..=3).contains(&args.len()),
        ScalarFunc::Trim | ScalarFunc::Ltrim | ScalarFunc::Rtrim => (1..=2).contains(&args.len()),
        ScalarFunc::Concat => true,
        ScalarFunc::ConcatWs => false,
        _ => false,
    };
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
    ) {
        return eval_mixed_concat(func, args, active, len);
    }
    crate::vectorize::eval_masked_scalar(args, active, out_type, len, |row| {
        eval_string_scalar(func, row, out_type)
    })
}

pub(crate) fn string_overflow() -> FunctionError {
    FunctionError::overflow("String result exceeds 16 MiB")
}

pub(crate) fn push_bounded_guarded(
    out: &mut String,
    s: &str,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let needed = out.len().saturating_add(s.len());
    if needed > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    reserve_guarded(out, needed, guard)?;
    out.push_str(s);
    Ok(())
}
