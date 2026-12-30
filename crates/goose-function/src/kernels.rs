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

mod arith;
mod between;
mod cast;
mod cmp;
pub(crate) mod cmp_words;
mod decimal_arith;
mod hash;

use std::fmt;

pub(crate) use arith::FloatCanonical;
#[cfg(feature = "test-utils")]
pub use arith::eval_abs;
pub(crate) use arith::eval_abs_active;
#[cfg(feature = "test-utils")]
pub use arith::eval_binary;
pub(crate) use arith::eval_binary_arith;
#[cfg(feature = "test-utils")]
pub use arith::eval_bit_not;
pub(crate) use arith::eval_bit_not_active;
pub use arith::eval_dictionary_broadcast;
#[cfg(feature = "test-utils")]
pub use arith::eval_unary_neg;
pub(crate) use arith::eval_unary_neg_active;
pub(crate) use arith::mask_vector;
pub use between::constant_matches_between;
pub use between::eval_between_selection;
pub use cast::cast_vector;
pub(crate) use cast::cast_vector_with_active;
pub use cast::eval_cast;
pub use cast::eval_try_cast;
#[cfg(feature = "test-utils")]
pub use cast::try_cast_vector;
pub(crate) use cmp::eval_cmp_or_logic;
#[cfg(feature = "test-utils")]
pub use cmp::eval_cmp_selection;
pub use cmp::eval_cmp_selection_with_active;
pub use cmp::eval_comparison;
#[cfg(feature = "test-utils")]
pub use cmp::eval_comparison_with_active;
pub use cmp::eval_distinct;
pub use cmp::eval_distinct_selection;
pub use cmp::eval_is_null;
pub use cmp::eval_is_null_with_active;
pub(crate) use cmp::eval_not;
pub use cmp::select_boolean;
pub(crate) use cmp_words::eval_masked_words;
pub(crate) use cmp_words::eval_prim_slice_words;
pub(crate) use cmp_words::eval_sparse_mask_bits;
pub(crate) use cmp_words::map_dictionary_selection;
pub use decimal_arith::decimal_magnitude_bound;
#[cfg(feature = "test-utils")]
pub use decimal_arith::try_adjusted_decimal_product;
pub use decimal_arith::try_adjusted_decimal_product_selected;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
pub use goose_ir::types::canonicalize_f32_nan;
pub use goose_ir::types::canonicalize_f64_nan;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::MutableBitmap;
use goose_vector::bitmap::SelectedIter;
use goose_vector::bitmap::SelectivityVector;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringViewBuilder;
use goose_vector::vector::Vector;
pub use hash::hash_key_column;
pub use hash::hash_key_column_scoped;
pub use hash::hash_key_row;
pub use hash::hash_vector;

use crate::vectorize::OutputRows;

pub const MAX_STRING_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct ByteCounter(pub(crate) usize);

impl fmt::Write for ByteCounter {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0 = self.0.saturating_add(s.len());
        Ok(())
    }
}

pub(crate) fn push_hex_bytes(bytes: &[u8], uppercase: bool, out: &mut String) {
    let table = if uppercase {
        b"0123456789ABCDEF"
    } else {
        b"0123456789abcdef"
    };
    out.reserve(bytes.len().saturating_mul(2));
    for &byte in bytes {
        out.push(table[(byte >> 4) as usize] as char);
        out.push(table[(byte & 0x0f) as usize] as char);
    }
}

pub(crate) fn variant_json_bytes(value: VariantRef<'_>) -> usize {
    let mut counter = ByteCounter(0);
    goose_ir::variant::json::write_variant_json_to(value, &mut counter)
        .expect("counting bytes cannot fail");
    counter.0
}

pub(crate) fn variant_scratch_bytes(value: VariantRef<'_>) -> usize {
    match value {
        VariantRef::JsonNull | VariantRef::String(_) => 0,
        VariantRef::Binary(bytes) => bytes.len().saturating_mul(2),
        VariantRef::Array(_) | VariantRef::Object(_) => variant_json_bytes(value),
        // Includes the sign and leading fractional zeros of a subnormal f64.
        _ => 352,
    }
}

pub(crate) fn variant_display_bytes(value: VariantRef<'_>) -> usize {
    match value {
        VariantRef::String(text) => text.len(),
        other => variant_scratch_bytes(other),
    }
}

pub(crate) fn eval_unary_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            // An untyped NULL operand still produces a BOOLEAN result.
            return Ok(Vector::new_null(DataType::Boolean, c.len));
        }
        if let ScalarValue::Boolean(b) = *c.value() {
            return Ok(Vector::new_constant(ScalarValue::Boolean(!b), c.len));
        }
        exn::bail!(VectorError::type_mismatch(format!(
            "NOT requires Boolean, got {:?}",
            c.value()
        )));
    }
    let negate = |flat: &FlatVector| match flat {
        FlatVector::Boolean { values, nulls } => Some(FlatVector::Boolean {
            values: values.bitwise_not(),
            nulls: nulls.clone(),
        }),
        _ => None,
    };
    match vec {
        Vector::Flat(f) => negate(f).map(Vector::Flat),
        Vector::Dictionary(d) => negate(&d.values).map(|values| {
            let mut result = d.clone();
            result.values = values.into();
            Vector::Dictionary(result)
        }),
        Vector::Constant(_) => unreachable!(),
    }
    .ok_or_else(|| {
        VectorError::type_mismatch(format!("NOT requires Boolean, got {:?}", vec.data_type()))
            .into()
    })
}

pub(crate) fn reserve_string_scratch(
    out: &mut String,
    needed: usize,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    if needed <= out.capacity() {
        return Ok(());
    }
    let cap_limit = MAX_STRING_BYTES.max(needed);
    let target = out.capacity().saturating_mul(2).max(needed).min(cap_limit);
    let chosen = if guard.try_reserve_total(target).is_ok() {
        target
    } else {
        guard.try_reserve_total(needed)?;
        needed
    };
    out.try_reserve_exact(chosen.saturating_sub(out.len()))
        .map_err(|_| VectorError::overflow("String result exceeds 16 MiB"))?;
    let actual = out.capacity();
    if actual > chosen {
        let _ = guard.try_reserve_total(actual);
    }
    Ok(())
}

#[inline]
pub(crate) fn write_string_case(
    input: &str,
    upper: bool,
    out: &mut String,
) -> exn::Result<(), VectorError> {
    let mut guard = EvalScratchGuard::default();
    write_string_case_guarded(input, upper, out, &mut guard)
}

#[inline]
fn write_string_case_guarded(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    out.clear();
    if input.is_ascii() {
        return append_ascii_case(input, upper, out, guard);
    }
    write_unicode_case(input, upper, out, guard)
}

#[inline]
fn append_ascii_case(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    let overflow = || VectorError::overflow("String result exceeds 16 MiB");
    let start = out.len();
    if input.len() > MAX_STRING_BYTES - start {
        exn::bail!(overflow());
    }
    reserve_string_scratch(out, start.saturating_add(input.len()), guard)?;
    out.push_str(input);
    if upper {
        out[start..].make_ascii_uppercase();
    } else {
        out[start..].make_ascii_lowercase();
    }
    Ok(())
}

// Keep the Unicode loop out of the per-row ASCII path.
#[inline(never)]
fn write_unicode_case(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    let overflow = || VectorError::overflow("String result exceeds 16 MiB");
    if !upper && input.contains('Σ') {
        // The standard library handles contextual final sigma across case-ignorable characters.
        let bytes = input
            .chars()
            .flat_map(char::to_lowercase)
            .map(char::len_utf8)
            .sum::<usize>();
        if bytes > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        let mut temp_guard = EvalScratchGuard::default();
        temp_guard.try_reserve_total(bytes)?;
        let lowercase = input.to_lowercase();
        reserve_string_scratch(out, out.len().saturating_add(lowercase.len()), guard)?;
        out.push_str(&lowercase);
        return Ok(());
    }
    // Only the span between the first and last non-ASCII characters
    // needs Unicode mapping. Both cut points are UTF-8 boundaries.
    let bytes = input.as_bytes();
    let first = bytes.iter().take_while(|b| b.is_ascii()).count();
    let end = bytes.len()
        - bytes[first..]
            .iter()
            .rev()
            .take_while(|b| b.is_ascii())
            .count();
    if first != 0 {
        append_ascii_case(&input[..first], upper, out, guard)?;
    }
    let middle = &input[first..end];
    let mut append = |ch: char| -> exn::Result<(), VectorError> {
        let needed = out.len().saturating_add(ch.len_utf8());
        if needed > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        reserve_string_scratch(out, needed, guard)?;
        out.push(ch);
        Ok(())
    };
    if upper {
        middle
            .chars()
            .flat_map(char::to_uppercase)
            .try_for_each(&mut append)?;
    } else {
        middle
            .chars()
            .flat_map(char::to_lowercase)
            .try_for_each(&mut append)?;
    }
    if end < input.len() {
        append_ascii_case(&input[end..], upper, out, guard)?;
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
pub fn convert_string_case(input: &str, upper: bool) -> exn::Result<String, VectorError> {
    let mut out = String::new();
    write_string_case(input, upper, &mut out)?;
    Ok(out)
}

#[cfg(feature = "test-utils")]
pub fn eval_string_upper_lower(vec: &Vector, upper: bool) -> exn::Result<Vector, VectorError> {
    eval_string_upper_lower_with_active(vec, upper, None)
}

pub(crate) fn eval_string_upper_lower_with_active(
    vec: &Vector,
    upper: bool,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        let ScalarValue::Utf8(s) = c.value() else {
            exn::bail!(VectorError::type_mismatch("Expected Utf8"));
        };
        let mut converted = String::new();
        let mut guard = EvalScratchGuard::default();
        write_string_case_guarded(s, upper, &mut converted, &mut guard)?;
        guard.transfer_to_scope();
        let constant = Vector::new_constant(ScalarValue::Utf8(converted), len);
        return constant.with_active_rows(active);
    }
    if vec.data_type() != DataType::Utf8 {
        exn::bail!(VectorError::type_mismatch("Expected Utf8"));
    }
    let selected = active.cloned().map(SelectivityVector::from_bitmap);
    let rows = OutputRows::new(len, selected.as_ref(), &DataType::Utf8);
    rows.reserve_expansion(&DataType::Utf8)?;
    let mut builder = StringViewBuilder::try_with_capacity(rows.capacity())?;
    if rows.sparse().is_none()
        && let Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii: true,
        }) = vec
    {
        let views = views.as_slice();
        let valid = combine_nulls(nulls.as_ref(), active);
        for (row, &view) in views.iter().enumerate() {
            if valid.as_ref().is_some_and(|m| !m.is_set(row)) {
                builder.append_null();
            } else {
                builder.try_append_ascii_case(view.as_bytes(buffers), upper)?;
            }
        }
        return Ok(Vector::Flat(builder.finish()));
    }
    let mut scratch = String::new();
    let mut scratch_guard = EvalScratchGuard::default();
    let indices = rows.sparse().map_or(
        SelectedIter::Range(0..len),
        SelectivityVector::iter_selected,
    );
    for row in indices {
        if active.is_some_and(|mask| !mask.is_set(row)) {
            builder.append_null();
            continue;
        }
        let text = match vec.decoded_row(row) {
            None => {
                builder.append_null();
                continue;
            }
            Some(goose_vector::DecodedRow::Flat(
                FlatVector::Utf8 {
                    views,
                    buffers,
                    is_ascii,
                    ..
                },
                i,
            )) => {
                if *is_ascii {
                    builder.try_append_ascii_case(views[i].as_bytes(buffers), upper)?;
                    continue;
                }
                if builder.append_inline_ascii_case(views[i], upper) {
                    continue;
                }
                views[i].try_as_str(buffers)?
            }
            Some(goose_vector::DecodedRow::Constant(ScalarValue::Utf8(text))) => text,
            _ => unreachable!("decoded UTF-8 row"),
        };
        if text.is_ascii() {
            builder.try_append_ascii_case(text.as_bytes(), upper)?;
            continue;
        }
        write_string_case_guarded(text, upper, &mut scratch, &mut scratch_guard)?;
        builder.try_append_str(&scratch)?;
    }
    Ok(rows.finish(builder.finish()))
}

fn char_count(bytes: &[u8]) -> usize {
    if bytes.is_ascii() {
        bytes.len()
    } else {
        bytes.iter().filter(|b| *b & 0xc0 != 0x80).count()
    }
}

#[cfg(feature = "test-utils")]
pub fn eval_string_length(vec: &Vector) -> exn::Result<Vector, VectorError> {
    eval_string_length_with_active(vec, None)
}

pub(crate) fn eval_string_length_with_active(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, false)
}

pub(crate) fn eval_octet_length(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, true)
}

fn eval_byte_length(
    vec: &Vector,
    active: Option<&Bitmap>,
    octets: bool,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Int32, len));
    }
    let overflow = || VectorError::overflow("String length exceeds INT");
    let expected = || VectorError::type_mismatch("Expected text or binary");
    if let Vector::Constant(c) = vec {
        let length = match c.value() {
            ScalarValue::Null(_) => return Ok(Vector::new_null(DataType::Int32, len)),
            ScalarValue::Utf8(text) => {
                if octets {
                    text.len()
                } else {
                    char_count(text.as_bytes())
                }
            }
            ScalarValue::Binary(bytes) if octets => bytes.len(),
            _ => return Err(expected().into()),
        };
        let length = i32::try_from(length).map_err(|_| overflow())?;
        return Vector::new_constant(ScalarValue::Int32(length), len).with_active_rows(active);
    }
    if let Some(mask) = active
        && mask.count_ones() <= len / 4
    {
        if vec.data_type() != DataType::Utf8 && !(octets && vec.data_type() == DataType::Binary) {
            return Err(expected().into());
        }
        let mut out = MutableBuffer::zeroed(len);
        let mut valid = MutableBitmap::new_all_unset(len);
        for row in mask.iter_set_bits() {
            if let Some(bytes) = cmp_words::byte_lane(vec, row) {
                let n = if octets {
                    bytes.len()
                } else {
                    char_count(bytes)
                };
                out[row] = i32::try_from(n).map_err(|_| overflow())?;
                valid.set(row);
            }
        }
        return Ok(Vector::Flat(FlatVector::Int32 {
            values: out.freeze(),
            nulls: Some(valid.freeze()),
        }));
    }
    let Vector::Flat(flat) = vec else {
        // Preserve the flat Int32 result while avoiding repeated scans of shared dictionary
        // entries.
        if vec.data_type() != DataType::Utf8 && !(octets && vec.data_type() == DataType::Binary) {
            return Err(expected().into());
        }
        if let Vector::Dictionary(dict) = vec
            && let FlatVector::Utf8 {
                views,
                nulls: dict_nulls,
                is_ascii,
                ..
            } = dict.values.as_ref()
            && (octets || *is_ascii)
        {
            let views = views.as_slice();
            let indices = dict.indices.as_slice();
            let outer_nulls = combine_nulls(dict.nulls.as_ref(), active);
            let mut out = MutableBuffer::zeroed(len);
            let mut valid = None;
            for (row, dst) in out.iter_mut().enumerate() {
                if outer_nulls.as_ref().is_none_or(|mask| mask.is_set(row)) {
                    let code = indices[row] as usize;
                    if dict_nulls.as_ref().is_none_or(|m| m.is_set(code)) {
                        *dst = i32::try_from(views[code].len).map_err(|_| overflow())?;
                        continue;
                    }
                }
                valid
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
            }
            return Ok(Vector::Flat(FlatVector::Int32 {
                values: out.freeze(),
                nulls: valid.map(MutableBitmap::freeze),
            }));
        }
        if let Vector::Dictionary(d) = vec {
            let dict_len = d.values.len();
            if dict_len == 0 {
                return Ok(Vector::new_null(DataType::Int32, len));
            }
            let active_rows = active.map_or(len, Bitmap::count_ones);
            let mut scratch = EvalScratchGuard::default();
            let scratch_bytes = dict_len
                .saturating_mul(size_of::<i32>())
                .saturating_add(dict_len.div_ceil(64) * size_of::<u64>());
            if dict_len < active_rows && scratch.try_reserve_total(scratch_bytes).is_ok() {
                let (outer_valid, used) = d.active_codes(active);
                let inner_nulls = d.values.nulls();
                let mut entry_lengths = vec![0i32; dict_len];
                match d.values.as_ref() {
                    FlatVector::Utf8 { views, .. } if octets => {
                        for code in used.iter_set_bits() {
                            if inner_nulls.is_none_or(|n| n.is_set(code)) {
                                entry_lengths[code] =
                                    i32::try_from(views[code].len).map_err(|_| overflow())?;
                            }
                        }
                    }
                    FlatVector::Binary { views, .. } if octets => {
                        for code in used.iter_set_bits() {
                            if inner_nulls.is_none_or(|n| n.is_set(code)) {
                                entry_lengths[code] =
                                    i32::try_from(views[code].0.len).map_err(|_| overflow())?;
                            }
                        }
                    }
                    FlatVector::Utf8 { views, buffers, .. } => {
                        for code in used.iter_set_bits() {
                            if inner_nulls.is_none_or(|n| n.is_set(code)) {
                                entry_lengths[code] =
                                    i32::try_from(char_count(views[code].as_bytes(buffers)))
                                        .map_err(|_| overflow())?;
                            }
                        }
                    }
                    _ => return Err(expected().into()),
                }
                let mut out = MutableBuffer::with_capacity(len);
                let indices = d.indices.as_slice();
                let out_nulls = if let Some(inner) = inner_nulls {
                    let mut valid = None;
                    for (row, &code) in indices.iter().enumerate() {
                        let idx = code as usize;
                        if outer_valid.as_ref().is_none_or(|m| m.is_set(row)) && inner.is_set(idx) {
                            out.push(entry_lengths[idx]);
                        } else {
                            out.push(0);
                            valid
                                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                                .unset(row);
                        }
                    }
                    valid.map(MutableBitmap::freeze)
                } else {
                    for (row, &code) in indices.iter().enumerate() {
                        if outer_valid.as_ref().is_none_or(|m| m.is_set(row)) {
                            out.push(entry_lengths[code as usize]);
                        } else {
                            out.push(0);
                        }
                    }
                    outer_valid
                };
                return Ok(Vector::Flat(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: out_nulls,
                }));
            }
        }
        let mut out = MutableBuffer::zeroed(len);
        let mut valid = None;
        for (row, dst) in out.iter_mut().enumerate() {
            if active.is_none_or(|mask| mask.is_set(row))
                && let Some(bytes) = cmp_words::byte_lane(vec, row)
            {
                let n = if octets {
                    bytes.len()
                } else {
                    char_count(bytes)
                };
                *dst = i32::try_from(n).map_err(|_| overflow())?;
            } else {
                valid
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
            }
        }
        return Ok(Vector::Flat(FlatVector::Int32 {
            values: out.freeze(),
            nulls: valid.map(MutableBitmap::freeze),
        }));
    };
    let nulls = combine_nulls(flat.nulls(), active);
    let mut out = MutableBuffer::with_capacity(len);
    macro_rules! write_lengths {
        ($views:expr, |$view:ident| $length:expr) => {
            for (row, $view) in $views.as_slice().iter().enumerate() {
                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                    i32::try_from($length).map_err(|_| overflow())?
                } else {
                    0
                });
            }
        };
    }
    match flat {
        FlatVector::Utf8 {
            views, is_ascii, ..
        } if octets || *is_ascii => write_lengths!(views, |view| view.len),
        FlatVector::Binary { views, .. } if octets => write_lengths!(views, |view| view.0.len),
        FlatVector::Utf8 { views, buffers, .. } => {
            write_lengths!(views, |view| char_count(view.as_bytes(buffers)))
        }
        _ => return Err(expected().into()),
    }
    Ok(Vector::Flat(FlatVector::Int32 {
        values: out.freeze(),
        nulls,
    }))
}
