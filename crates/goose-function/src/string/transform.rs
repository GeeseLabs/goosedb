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

//! Zero-copy `StringView` slicing and scratch-buffered UTF-8 character transformations.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Int64Type;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::MAX_STRING_BYTES;
use crate::error::FunctionError;
use crate::kernels::cast_vector_with_active;
use crate::string::reserve_guarded;
use crate::string::string_overflow;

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

#[inline]
pub(crate) fn subslice_range(text: &str, sub: &str) -> (usize, usize) {
    if sub.is_empty() {
        (0, 0)
    } else {
        let start = sub.as_ptr() as usize - text.as_ptr() as usize;
        debug_assert!(start + sub.len() <= text.len());
        (start, sub.len())
    }
}

#[inline]
fn edge_ascii_range(byte_len: usize, count: i64, left: bool) -> (usize, usize) {
    let n = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
    let boundary = if left == (count >= 0) {
        n.min(byte_len)
    } else {
        byte_len.saturating_sub(n)
    };
    if left {
        (0, boundary)
    } else {
        (boundary, byte_len - boundary)
    }
}

#[inline]
fn substring_ascii_range(byte_len: usize, offset: i64, length: Option<i64>) -> (usize, usize) {
    let len128 = byte_len as i128;
    let start = if offset < 0 {
        len128 + i128::from(offset)
    } else {
        i128::from(offset) - 1
    };
    let clamp = |index: i128| index.clamp(0, len128) as usize;
    let Some(length) = length else {
        let lo = clamp(start);
        return (lo, byte_len - lo);
    };
    let other = start + i128::from(length);
    let lo = clamp(start.min(other));
    let hi = clamp(start.max(other));
    (lo, hi - lo)
}

/// Zero-copy `StringView` slicer over a `FlatVector::Utf8`.
///
/// For each active non-null row, `compute_slice` returns `Some((byte_start, byte_len))` within
/// the row's UTF-8 bytes (or `None` to emit NULL).
/// - Results `<= 12` bytes become inline `StringView`s with zero buffer references.
/// - Results `> 12` bytes share `Arc::clone(buffers)` with adjusted byte offset and recomputed
///   4-byte prefix, copying zero payload bytes.
/// - When no row emits an out-of-line slice, `buffers` is empty so the parent slab is released.
pub(crate) fn slice_flat_utf8_views(
    views: &[StringView],
    buffers: &Arc<Vec<StringBuffer>>,
    input_nulls: Option<&Bitmap>,
    is_ascii: bool,
    active: Option<&SelectivityVector>,
    mut compute_slice: impl FnMut(usize, StringView, &[u8]) -> Option<(usize, usize)>,
) -> exn::Result<Vector, FunctionError> {
    let len = views.len();
    if goose_vector::eval_memory::is_active() {
        let desc = len
            .saturating_mul(std::mem::size_of::<StringView>())
            .saturating_add(len.div_ceil(8));
        goose_vector::eval_memory::try_reserve_eval_bytes(desc)
            .map_err(FunctionError::from_vector)?;
    }
    let mut out_views = MutableBuffer::<StringView>::with_capacity(len);
    let mut out_nulls = MutableBitmap::with_capacity(len);
    let mut has_nulls = false;
    let mut used_ool = false;
    for (row, &view) in views.iter().enumerate() {
        if active.is_some_and(|m| !m.is_selected(row))
            || input_nulls.is_some_and(|n| !n.is_set(row))
        {
            out_views.push(StringView::default());
            out_nulls.push(false);
            has_nulls = true;
            continue;
        }
        let bytes = view.as_bytes(buffers);
        match compute_slice(row, view, bytes) {
            Some((byte_start, byte_len)) => {
                debug_assert!(byte_start + byte_len <= bytes.len());
                let sub = &bytes[byte_start..byte_start + byte_len];
                if byte_len <= StringView::INLINE_MAX {
                    out_views.push(StringView::new_inline(sub));
                } else {
                    debug_assert!(!view.is_inline());
                    let (buf_idx, orig_offset) = view.out_of_line_loc();
                    let new_offset = orig_offset + byte_start as u32;
                    out_views.push(StringView::new_out_of_line(sub, buf_idx, new_offset));
                    used_ool = true;
                }
                out_nulls.push(true);
            }
            None => {
                out_views.push(StringView::default());
                out_nulls.push(false);
                has_nulls = true;
            }
        }
    }
    let out_buffers = if used_ool {
        Arc::clone(buffers)
    } else {
        Arc::new(Vec::new())
    };
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: out_views.freeze(),
        buffers: out_buffers,
        nulls: has_nulls.then(|| out_nulls.freeze()),
        is_ascii,
    }))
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

pub(crate) fn substring_slice(text: &str, offset: i64, length: Option<i64>) -> &str {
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

pub(crate) fn trim_text<'a>(text: &'a str, trim_chars: Option<&str>, func: ScalarFunc) -> &'a str {
    let predicate =
        |ch: char| trim_chars.map_or_else(|| ch.is_whitespace(), |set| set.contains(ch));
    match func {
        ScalarFunc::Ltrim => text.trim_start_matches(predicate),
        ScalarFunc::Rtrim => text.trim_end_matches(predicate),
        _ => text.trim_matches(predicate),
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

fn replace_into<'a>(
    s: &'a str,
    from: &str,
    to: &str,
    out: &'a mut String,
    guard: &mut EvalScratchGuard,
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

const ASCII_DELETE: u8 = 0xFF;
const SMALL_UTF8_LIMIT: usize = 16;

enum TranslatePlan {
    /// Empty `from` or every distinct source character maps to itself.
    Identity,
    /// Pure-ASCII `from` and `to`: each entry is either the mapped ASCII byte (`0..=127`)
    /// or `ASCII_DELETE` (`0xFF`). In valid UTF-8, multi-byte characters only contain bytes
    /// `>= 0x80` and pass through unchanged without decoding.
    Ascii([u8; 128]),
    /// Compact stack-allocated linear lookup for non-ASCII maps with at most 16 distinct keys.
    SmallUtf8 {
        entries: [(char, Option<char>); SMALL_UTF8_LIMIT],
        len: u8,
    },
    /// Hash lookup for larger non-ASCII translation maps.
    LargeUtf8(HashMap<char, Option<char>>),
}

impl TranslatePlan {
    fn build(from: &str, to: &str) -> Self {
        if from.is_empty() {
            return Self::Identity;
        }
        if from.is_ascii() && to.is_ascii() {
            let mut table: [u8; 128] = std::array::from_fn(|i| i as u8);
            let mut seen_mask: u128 = 0;
            let mut changed = false;
            let to_bytes = to.as_bytes();
            for (i, &fb) in from.as_bytes().iter().enumerate() {
                let bit = 1u128 << fb;
                if (seen_mask & bit) == 0 {
                    seen_mask |= bit;
                    let mapped = to_bytes.get(i).copied().unwrap_or(ASCII_DELETE);
                    table[usize::from(fb)] = mapped;
                    if mapped != fb {
                        changed = true;
                    }
                }
            }
            return if changed {
                Self::Ascii(table)
            } else {
                Self::Identity
            };
        }
        let mut entries = [('\0', None); SMALL_UTF8_LIMIT];
        let mut len = 0usize;
        let mut overflow: Option<HashMap<char, Option<char>>> = None;
        let mut changed = false;
        let mut to_iter = to.chars();
        for fc in from.chars() {
            let rep = to_iter.next();
            if let Some(map) = &mut overflow {
                map.entry(fc).or_insert_with(|| {
                    if rep != Some(fc) {
                        changed = true;
                    }
                    rep
                });
            } else if !entries[..len].iter().any(|&(k, _)| k == fc) {
                if rep != Some(fc) {
                    changed = true;
                }
                if len < SMALL_UTF8_LIMIT {
                    entries[len] = (fc, rep);
                    len += 1;
                } else {
                    let mut map = HashMap::with_capacity(SMALL_UTF8_LIMIT * 2);
                    for &(k, v) in &entries {
                        map.insert(k, v);
                    }
                    map.insert(fc, rep);
                    overflow = Some(map);
                }
            }
        }
        if !changed {
            Self::Identity
        } else if let Some(map) = overflow {
            Self::LargeUtf8(map)
        } else {
            Self::SmallUtf8 {
                entries,
                len: len as u8,
            }
        }
    }

    fn apply<'a>(
        &self,
        s: &'a str,
        out: &'a mut String,
        guard: &mut EvalScratchGuard,
    ) -> exn::Result<&'a str, FunctionError> {
        if s.is_empty() {
            return Ok(s);
        }
        match self {
            Self::Identity => Ok(s),
            Self::Ascii(table) => apply_ascii_translate(s, table, out, guard),
            Self::SmallUtf8 { entries, len } => {
                let slice = &entries[..usize::from(*len)];
                apply_utf8_translate(s, out, guard, |ch| {
                    slice.iter().find(|&&(k, _)| k == ch).map(|&(_, v)| v)
                })
            }
            Self::LargeUtf8(map) => apply_utf8_translate(s, out, guard, |ch| map.get(&ch).copied()),
        }
    }
}

fn apply_ascii_translate<'a>(
    s: &'a str,
    table: &[u8; 128],
    out: &'a mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<&'a str, FunctionError> {
    let bytes = s.as_bytes();
    let Some(first_diff) = bytes
        .iter()
        .position(|&b| b < 128 && table[usize::from(b)] != b)
    else {
        return Ok(s);
    };
    reserve_guarded(out, bytes.len(), guard)?;
    out.push_str(&s[..first_diff]);
    let mut copy_start = first_diff;
    let mut i = first_diff;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 128 {
            let mapped = table[usize::from(b)];
            if mapped != b {
                if copy_start < i {
                    out.push_str(&s[copy_start..i]);
                }
                if mapped < 128 {
                    out.push(char::from(mapped));
                }
                copy_start = i + 1;
            }
        }
        i += 1;
    }
    if copy_start < bytes.len() {
        out.push_str(&s[copy_start..]);
    }
    Ok(out)
}

fn push_guarded_str(
    out: &mut String,
    slice: &str,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let needed = out.len().saturating_add(slice.len());
    if needed > out.capacity() {
        reserve_guarded(out, needed, guard)?;
    }
    out.push_str(slice);
    Ok(())
}

fn push_guarded_char(
    out: &mut String,
    ch: char,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let needed = out.len().saturating_add(ch.len_utf8());
    if needed > out.capacity() {
        reserve_guarded(out, needed, guard)?;
    }
    out.push(ch);
    Ok(())
}

fn apply_utf8_translate<'a>(
    s: &'a str,
    out: &'a mut String,
    guard: &mut EvalScratchGuard,
    lookup: impl Fn(char) -> Option<Option<char>>,
) -> exn::Result<&'a str, FunctionError> {
    let mut iter = s.char_indices();
    let mut first_hit = None;
    for (at, ch) in &mut iter {
        if let Some(rep) = lookup(ch)
            && rep != Some(ch)
        {
            first_hit = Some((at, ch, rep));
            break;
        }
    }
    let Some((first_at, first_ch, first_rep)) = first_hit else {
        return Ok(s);
    };
    reserve_guarded(out, s.len(), guard)?;
    out.push_str(&s[..first_at]);
    if let Some(rep) = first_rep {
        push_guarded_char(out, rep, guard)?;
    }
    let mut copy_start = first_at + first_ch.len_utf8();
    for (at, ch) in iter {
        if let Some(rep) = lookup(ch)
            && rep != Some(ch)
        {
            if copy_start < at {
                push_guarded_str(out, &s[copy_start..at], guard)?;
            }
            if let Some(rep) = rep {
                push_guarded_char(out, rep, guard)?;
            }
            copy_start = at + ch.len_utf8();
        }
    }
    if copy_start < s.len() {
        push_guarded_str(out, &s[copy_start..], guard)?;
    }
    Ok(out)
}

// Grow in powers of two so large repeats need logarithmically many copies.
fn append_repeated(
    out: &mut String,
    text: &str,
    count: usize,
    guard: &mut EvalScratchGuard,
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
            &mut EvalScratchGuard,
        ) -> exn::Result<Option<&'s str>, FunctionError>,
    ) -> exn::Result<Vector, FunctionError> {
        let len = self.len;
        let mut scratch = String::new();
        let mut scratch_guard = EvalScratchGuard::default();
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

pub(crate) fn eval_transform(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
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
                cast_vector_with_active(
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
        ScalarFunc::Left | ScalarFunc::Right => {
            let count_vec = cast_number(args[1], constant, active)?;
            let count = count_vec.view::<Int64Type>().expect("checked Int64");
            let is_left = func == ScalarFunc::Left;
            if !constant
                && let Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii,
                }) = args[0]
            {
                return slice_flat_utf8_views(
                    views.as_slice(),
                    buffers,
                    nulls.as_ref(),
                    *is_ascii,
                    active,
                    |row, view, bytes| {
                        let n = count.get(row)?.0;
                        if *is_ascii {
                            Some(edge_ascii_range(view.len as usize, n, is_left))
                        } else {
                            let s = std::str::from_utf8(bytes)
                                .expect("StringView bytes must be valid UTF-8");
                            Some(subslice_range(s, edge_slice(s, n, is_left)))
                        }
                    },
                );
            }
            batch.map(|row, s, _, _| Ok(count.get(row).map(|n| edge_slice(s, n.0, is_left))))
        }
        ScalarFunc::SplitPart => {
            let delimiter = text(args[1])?;
            let index_vec = cast_number(args[2], constant, active)?;
            let index = index_vec.view::<Int64Type>().expect("checked Int64");
            if !constant
                && let Vector::Flat(FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii,
                }) = args[0]
            {
                return slice_flat_utf8_views(
                    views.as_slice(),
                    buffers,
                    nulls.as_ref(),
                    *is_ascii,
                    active,
                    |row, _, bytes| {
                        let (d, i) = delimiter.get(row).zip(index.get(row))?;
                        let s = std::str::from_utf8(bytes)
                            .expect("StringView bytes must be valid UTF-8");
                        Some(subslice_range(s, split_part(s, d, i.0)))
                    },
                );
            }
            batch.map(|row, s, _, _| {
                Ok(delimiter
                    .get(row)
                    .zip(index.get(row))
                    .map(|(d, i)| split_part(s, d, i.0)))
            })
        }
        ScalarFunc::Replace => {
            let from = text(args[1])?;
            let to = text(args[2])?;
            batch.map(|row, s, scratch, guard| {
                from.get(row)
                    .zip(to.get(row))
                    .map(|(f, t)| replace_into(s, f, t, scratch, guard))
                    .transpose()
            })
        }
        ScalarFunc::Translate => {
            let from = text(args[1])?;
            let to = text(args[2])?;
            if let (
                VectorView::Const { value: Some(f), .. },
                VectorView::Const { value: Some(t), .. },
            ) = (from, to)
            {
                let plan = TranslatePlan::build(f, t);
                return batch.map(|_, s, scratch, guard| plan.apply(s, scratch, guard).map(Some));
            }
            batch.map(|row, s, scratch, guard| {
                from.get(row)
                    .zip(to.get(row))
                    .map(|(f, t)| TranslatePlan::build(f, t).apply(s, scratch, guard))
                    .transpose()
            })
        }
        ScalarFunc::Lpad | ScalarFunc::Rpad => {
            let count_vec = cast_number(args[1], constant, active)?;
            let count = count_vec.view::<Int64Type>().expect("checked Int64");
            let pad = args.get(2).map(|v| text(v)).transpose()?;
            batch.map(|row, s, scratch, guard| {
                let pad = pad.as_ref().map_or(Some(" "), |v| v.get(row));
                let Some((n, pad)) = count.get(row).zip(pad) else {
                    return Ok(None);
                };
                let len = usize::try_from(n.0.max(0)).map_err(|_| string_overflow())?;
                Ok(Some(pad_to(
                    s,
                    len,
                    pad,
                    func == ScalarFunc::Lpad,
                    scratch,
                    guard,
                )?))
            })
        }
        ScalarFunc::Repeat => {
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
        ScalarFunc::Reverse => batch.map(|_, s, scratch, guard| {
            reserve_guarded(scratch, s.len(), guard)?;
            scratch.extend(s.chars().rev());
            Ok(Some(scratch))
        }),
        _ => unreachable!("text transformation"),
    }
}

pub(crate) fn eval_substring(
    raw_text: &Vector,
    text: VectorView<'_, Utf8Type>,
    start: VectorView<'_, Int64Type>,
    length: Option<VectorView<'_, Int64Type>>,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if let Vector::Flat(FlatVector::Utf8 {
        views,
        buffers,
        nulls,
        is_ascii,
    }) = raw_text
    {
        return slice_flat_utf8_views(
            views.as_slice(),
            buffers,
            nulls.as_ref(),
            *is_ascii,
            active,
            |row, view, bytes| {
                let start_val = start.get(row)?.0;
                let len_val = match length {
                    Some(v) => Some(v.get(row)?.0),
                    None => None,
                };
                if *is_ascii {
                    Some(substring_ascii_range(view.len as usize, start_val, len_val))
                } else {
                    let s =
                        std::str::from_utf8(bytes).expect("StringView bytes must be valid UTF-8");
                    Some(subslice_range(s, substring_slice(s, start_val, len_val)))
                }
            },
        );
    }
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

fn pad_to<'a>(
    s: &'a str,
    length: usize,
    pad: &str,
    left: bool,
    out: &'a mut String,
    guard: &mut EvalScratchGuard,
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
