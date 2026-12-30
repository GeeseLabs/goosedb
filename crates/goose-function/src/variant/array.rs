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

//! Vectorized Variant array scalar kernels (`ARRAY_CONTAINS`, `ARRAY_POSITION`, `ARRAY_CONCAT`,
//! `ARRAY_COMPACT`, `ARRAY_DISTINCT`, `ARRAY_SORT`, `ARRAY_TO_STRING`, `ARRAYS_OVERLAP`).

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::variant::ArrayRef;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::FunctionError;
use crate::variant::append_row_to_variant;
use crate::variant::eval_unary_variant_transform;
use crate::variant::text_at;

fn strict_array_at<'a>(
    v: &'a Vector,
    row: usize,
    fn_name: &str,
) -> exn::Result<Option<ArrayRef<'a>>, FunctionError> {
    match v.variant_at(row) {
        None => Ok(None),
        Some(VariantRef::Array(arr)) => Ok(Some(arr)),
        Some(other) => exn::bail!(FunctionError::invalid_sql(format!(
            "{fn_name} expects a Variant array, got {}",
            other.type_name()
        ))),
    }
}

fn require_array<'a>(v: VariantRef<'a>, fn_name: &str) -> exn::Result<ArrayRef<'a>, FunctionError> {
    match v {
        VariantRef::Array(arr) => Ok(arr),
        other => exn::bail!(FunctionError::invalid_sql(format!(
            "{fn_name} expects a Variant array, got {}",
            other.type_name()
        ))),
    }
}

fn encode_needle<'a>(
    val: &'a Vector,
    row: usize,
    vb: &mut VariantBuilder,
    buf: &'a mut Vec<u8>,
) -> exn::Result<Option<VariantRef<'a>>, FunctionError> {
    if val.is_null(row) {
        return Ok(None);
    }
    if val.data_type() == DataType::Variant {
        return Ok(val.variant_at(row));
    }
    vb.clear();
    buf.clear();
    append_row_to_variant(val, row, vb)?;
    vb.finish_append_to(buf).map_err(FunctionError::from_ir)?;
    Ok(Some(VariantRef::from_trusted_bytes(buf)))
}

/// Shared needle-lookup driver for `ARRAY_CONTAINS` and `ARRAY_POSITION`.
/// Returns `Ok(Some(vec))` on constant/empty fast paths, or runs `on_row(row, found)` for each
/// row and returns `Ok(None)` so the caller can finalize its typed builder.
fn eval_array_needle_search(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
    fn_name: &str,
    out_dt: DataType,
    on_const_match: impl FnOnce(Option<usize>) -> ScalarValue,
    mut on_row: impl FnMut(usize, Option<Option<usize>>),
) -> exn::Result<Option<Vector>, FunctionError> {
    let arr_vec = args[0];
    let val_vec = args[1];
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
        || val_vec.data_type() == DataType::Null
    {
        return Ok(Some(Vector::new_null(out_dt, len)));
    }
    let mut vb = VariantBuilder::new();
    let mut needle_buf = Vec::new();
    if arr_vec.broadcast_value().is_some() && val_vec.broadcast_value().is_some() {
        if arr_vec.is_null(0) || val_vec.is_null(0) {
            return Ok(Some(Vector::new_null(out_dt, len)));
        }
        let Some(arr) = strict_array_at(arr_vec, 0, fn_name)? else {
            return Ok(Some(Vector::new_null(out_dt, len)));
        };
        let Some(needle) = encode_needle(val_vec, 0, &mut vb, &mut needle_buf)? else {
            return Ok(Some(Vector::new_null(out_dt, len)));
        };
        let pos = arr.iter().position(|e| e == needle);
        return Ok(Some(Vector::new_constant(on_const_match(pos), len)));
    }

    let const_needle_buf = if val_vec.broadcast_value().is_some() {
        if val_vec.is_null(0) {
            return Ok(Some(Vector::new_null(out_dt, len)));
        }
        let mut buf = Vec::new();
        if val_vec.data_type() != DataType::Variant {
            vb.clear();
            append_row_to_variant(val_vec, 0, &mut vb)?;
            vb.finish_append_to(&mut buf)
                .map_err(FunctionError::from_ir)?;
        }
        Some(buf)
    } else {
        None
    };

    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row))
            || arr_vec.is_null(row)
            || val_vec.is_null(row)
        {
            on_row(row, None);
            continue;
        }
        let Some(arr) = strict_array_at(arr_vec, row, fn_name)? else {
            on_row(row, None);
            continue;
        };
        let needle = match &const_needle_buf {
            Some(_) if val_vec.data_type() == DataType::Variant => {
                val_vec.variant_at(0).expect("non-null constant variant")
            }
            Some(buf) => VariantRef::from_trusted_bytes(buf),
            None => encode_needle(val_vec, row, &mut vb, &mut needle_buf)?
                .expect("non-null val checked above"),
        };
        on_row(row, Some(arr.iter().position(|e| e == needle)));
    }
    Ok(None)
}

/// `ARRAY_CONTAINS(arr, val)` -> `Boolean`.
pub(crate) fn eval_array_contains(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut vals = MutableBitmap::with_capacity(len);
    let mut nulls: Option<MutableBitmap> = None;
    if let Some(fast) = eval_array_needle_search(
        args,
        active,
        len,
        "ARRAY_CONTAINS",
        DataType::Boolean,
        |pos| ScalarValue::Boolean(pos.is_some()),
        |row, found| match found {
            Some(pos) => vals.push(pos.is_some()),
            None => {
                nulls
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
                vals.push(false);
            }
        },
    )? {
        return Ok(fast);
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: vals.freeze(),
        nulls: nulls.map(MutableBitmap::freeze),
    }))
}

/// `ARRAY_POSITION(arr, val)` -> 1-based `Int64` position, or `NULL` when absent.
pub(crate) fn eval_array_position(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut out_vals = Vec::with_capacity(len);
    let mut out_nulls: Option<MutableBitmap> = None;
    if let Some(fast) = eval_array_needle_search(
        args,
        active,
        len,
        "ARRAY_POSITION",
        DataType::Int64,
        |pos| match pos {
            Some(idx) => ScalarValue::Int64((idx + 1) as i64),
            None => ScalarValue::Null(DataType::Int64),
        },
        |row, found| match found.flatten() {
            Some(idx) => out_vals.push((idx + 1) as i64),
            None => {
                out_nulls
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
                out_vals.push(0);
            }
        },
    )? {
        return Ok(fast);
    }
    Ok(Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&out_vals),
        nulls: out_nulls.map(MutableBitmap::freeze),
    }))
}

/// `ARRAY_CONCAT(a, b[, ...])` -> `Variant` array.
pub(crate) fn eval_array_concat(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || args.iter().any(|a| a.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if args.iter().all(|a| a.broadcast_value().is_some()) {
        if args.iter().any(|a| a.is_null(0)) {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let mut arrays = Vec::with_capacity(args.len());
        for arg in args {
            let Some(arr) = strict_array_at(arg, 0, "ARRAY_CONCAT")? else {
                return Ok(Vector::new_null(DataType::Variant, len));
            };
            arrays.push(arr);
        }
        let mut vb = VariantBuilder::new();
        vb.begin_array();
        for arr in arrays {
            for elem in arr.iter() {
                vb.add_value(elem).map_err(FunctionError::from_ir)?;
            }
        }
        vb.end_array().map_err(FunctionError::from_ir)?;
        let out_v = vb.finish().map_err(FunctionError::from_ir)?;
        goose_vector::eval_memory::try_reserve_eval_bytes(out_v.as_bytes().len())
            .map_err(FunctionError::from_vector)?;
        return Ok(Vector::new_constant(ScalarValue::Variant(out_v), len));
    }

    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    let mut arrays = Vec::with_capacity(args.len());
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || args.iter().any(|a| a.is_null(row)) {
            out.append_null();
            continue;
        }
        arrays.clear();
        let mut payload = 0usize;
        let mut entries = 0usize;
        for arg in args {
            let arr =
                strict_array_at(arg, row, "ARRAY_CONCAT")?.expect("non-null arg checked above");
            payload = payload.saturating_add(VariantRef::Array(arr).encoded_size_upper_bound());
            entries = entries.saturating_add(arr.len());
            arrays.push(arr);
        }
        if goose_vector::eval_memory::is_active() {
            out.try_reserve_row(payload, entries)
                .map_err(FunctionError::from_vector)?;
        }
        vb.clear();
        vb.begin_array();
        for arr in &arrays {
            for elem in arr.iter() {
                vb.add_value(elem).map_err(FunctionError::from_ir)?;
            }
        }
        vb.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut vb)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

/// `ARRAY_COMPACT(arr)` -> removes JSON `null` elements while preserving order.
pub(crate) fn eval_array_compact(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    eval_unary_variant_transform(arg, active, len, "ARRAY_COMPACT", (), |v, vb, (), out| {
        let arr = require_array(v, "ARRAY_COMPACT")?;
        if let Some(out) = out
            && goose_vector::eval_memory::is_active()
        {
            out.try_reserve_row(VariantRef::Array(arr).encoded_size_upper_bound(), arr.len())
                .map_err(FunctionError::from_vector)?;
        }
        vb.begin_array();
        for elem in arr.iter() {
            if !elem.is_json_null() {
                vb.add_value(elem).map_err(FunctionError::from_ir)?;
            }
        }
        vb.end_array().map_err(FunctionError::from_ir)?;
        Ok(())
    })
}

/// `ARRAY_DISTINCT(arr)` -> deduplicates elements preserving first-occurrence order.
pub(crate) fn eval_array_distinct(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    eval_unary_variant_transform(
        arg,
        active,
        len,
        "ARRAY_DISTINCT",
        EvalScratchGuard::default(),
        |v, vb, scratch, out| {
            let arr = require_array(v, "ARRAY_DISTINCT")?;
            if goose_vector::eval_memory::is_active() {
                scratch
                    .try_reserve_total(arr.len().saturating_mul(size_of::<VariantRef<'_>>() * 2))
                    .map_err(FunctionError::from_vector)?;
                if let Some(out) = out {
                    out.try_reserve_row(
                        VariantRef::Array(arr).encoded_size_upper_bound(),
                        arr.len(),
                    )
                    .map_err(FunctionError::from_vector)?;
                }
            }
            let mut seen: HashSet<VariantRef<'_>> = HashSet::with_capacity(arr.len());
            vb.begin_array();
            for elem in arr.iter() {
                if seen.insert(elem) {
                    vb.add_value(elem).map_err(FunctionError::from_ir)?;
                }
            }
            vb.end_array().map_err(FunctionError::from_ir)?;
            Ok(())
        },
    )
}

fn parse_sort_direction(raw: &str) -> exn::Result<bool, FunctionError> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("ASC") {
        Ok(true)
    } else if trimmed.eq_ignore_ascii_case("DESC") {
        Ok(false)
    } else {
        exn::bail!(FunctionError::invalid_sql(format!(
            "ARRAY_SORT direction must be 'ASC' or 'DESC', got '{raw}'"
        )))
    }
}

/// `ARRAY_SORT(arr[, 'ASC' | 'DESC'])` -> deterministically sorted `Variant` array.
pub(crate) fn eval_array_sort(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let arr_vec = args[0];
    let dir_vec = args.get(1).copied();
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
        || dir_vec.is_some_and(|d| d.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }

    let all_constant = arr_vec.broadcast_value().is_some()
        && dir_vec.is_none_or(|d| d.broadcast_value().is_some());
    if all_constant {
        if arr_vec.is_null(0) || dir_vec.is_some_and(|d| d.is_null(0)) {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let asc = match dir_vec {
            Some(d) => match text_at(d, 0)? {
                Some(s) => parse_sort_direction(s)?,
                None => return Ok(Vector::new_null(DataType::Variant, len)),
            },
            None => true,
        };
        let Some(arr) = strict_array_at(arr_vec, 0, "ARRAY_SORT")? else {
            return Ok(Vector::new_null(DataType::Variant, len));
        };
        let mut scratch = EvalScratchGuard::default();
        if goose_vector::eval_memory::is_active() {
            scratch
                .try_reserve_total(arr.len().saturating_mul(size_of::<VariantRef<'_>>()))
                .map_err(FunctionError::from_vector)?;
        }
        let mut elems: Vec<VariantRef<'_>> = arr.iter().collect();
        if asc {
            elems.sort();
        } else {
            elems.sort_by(|a, b| b.cmp(a));
        }
        let mut vb = VariantBuilder::new();
        vb.begin_array();
        for elem in elems {
            vb.add_value(elem).map_err(FunctionError::from_ir)?;
        }
        vb.end_array().map_err(FunctionError::from_ir)?;
        let out_v = vb.finish().map_err(FunctionError::from_ir)?;
        goose_vector::eval_memory::try_reserve_eval_bytes(out_v.as_bytes().len())
            .map_err(FunctionError::from_vector)?;
        return Ok(Vector::new_constant(ScalarValue::Variant(out_v), len));
    }

    let mut const_asc: Option<Option<bool>> = None;
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    let mut scratch = EvalScratchGuard::default();
    let mut elems: Vec<VariantRef<'_>> = Vec::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row))
            || arr_vec.is_null(row)
            || dir_vec.is_some_and(|d| d.is_null(row))
        {
            out.append_null();
            continue;
        }
        let asc = match dir_vec {
            None => true,
            Some(d) if d.broadcast_value().is_some() => {
                if const_asc.is_none() {
                    const_asc = Some(match text_at(d, 0)? {
                        Some(s) => Some(parse_sort_direction(s)?),
                        None => None,
                    });
                }
                match const_asc.flatten() {
                    Some(v) => v,
                    None => {
                        out.append_null();
                        continue;
                    }
                }
            }
            Some(d) => match text_at(d, row)? {
                Some(s) => parse_sort_direction(s)?,
                None => {
                    out.append_null();
                    continue;
                }
            },
        };
        let arr = strict_array_at(arr_vec, row, "ARRAY_SORT")?.expect("non-null checked above");
        if goose_vector::eval_memory::is_active() {
            scratch
                .try_reserve_total(arr.len().saturating_mul(size_of::<VariantRef<'_>>()))
                .map_err(FunctionError::from_vector)?;
            out.try_reserve_row(VariantRef::Array(arr).encoded_size_upper_bound(), arr.len())
                .map_err(FunctionError::from_vector)?;
        }
        elems.clear();
        elems.extend(arr.iter());
        if asc {
            elems.sort();
        } else {
            elems.sort_by(|a, b| b.cmp(a));
        }
        vb.clear();
        vb.begin_array();
        for &elem in &elems {
            vb.add_value(elem).map_err(FunctionError::from_ir)?;
        }
        vb.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut vb)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

fn format_array_to_string(
    arr: ArrayRef<'_>,
    sep: &str,
    joined: &mut String,
    elem_scratch: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    joined.clear();
    let mut first = true;
    for elem in arr.iter() {
        let Some(text) = elem.display_text(elem_scratch) else {
            continue;
        };
        let added = if first {
            text.len()
        } else {
            sep.len().saturating_add(text.len())
        };
        let new_len = joined.len().saturating_add(added);
        if new_len > crate::MAX_STRING_BYTES {
            exn::bail!(FunctionError::overflow(
                "ARRAY_TO_STRING exceeds maximum string length"
            ));
        }
        if goose_vector::eval_memory::is_active() {
            guard
                .try_reserve_total(new_len)
                .map_err(FunctionError::from_vector)?;
        }
        if !first {
            joined.push_str(sep);
        }
        joined.push_str(text);
        first = false;
    }
    Ok(())
}

/// `ARRAY_TO_STRING(arr, sep)` -> `Utf8`, skipping JSON `null` elements.
pub(crate) fn eval_array_to_string(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let arr_vec = args[0];
    let sep_vec = args[1];
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
        || sep_vec.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }

    let mut joined = String::new();
    let mut elem_scratch = String::new();
    let mut guard = EvalScratchGuard::default();

    if arr_vec.broadcast_value().is_some() && sep_vec.broadcast_value().is_some() {
        if arr_vec.is_null(0) || sep_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        let Some(arr) = strict_array_at(arr_vec, 0, "ARRAY_TO_STRING")? else {
            return Ok(Vector::new_null(DataType::Utf8, len));
        };
        let Some(sep) = text_at(sep_vec, 0)? else {
            return Ok(Vector::new_null(DataType::Utf8, len));
        };
        format_array_to_string(arr, sep, &mut joined, &mut elem_scratch, &mut guard)?;
        guard.transfer_to_scope();
        return Ok(Vector::new_constant(ScalarValue::Utf8(joined), len));
    }

    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row))
            || arr_vec.is_null(row)
            || sep_vec.is_null(row)
        {
            out.append_null();
            continue;
        }
        let Some(arr) = strict_array_at(arr_vec, row, "ARRAY_TO_STRING")? else {
            out.append_null();
            continue;
        };
        let Some(sep) = text_at(sep_vec, row)? else {
            out.append_null();
            continue;
        };
        format_array_to_string(arr, sep, &mut joined, &mut elem_scratch, &mut guard)?;
        out.try_append_str(&joined)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

fn check_arrays_overlap<'a>(
    a: ArrayRef<'a>,
    b: ArrayRef<'a>,
    seen: &mut HashSet<VariantRef<'a>>,
    scratch: &mut EvalScratchGuard,
) -> exn::Result<bool, FunctionError> {
    if a.is_empty() || b.is_empty() {
        return Ok(false);
    }
    let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    if small.len() <= 8 && large.len() <= 8 {
        for x in small.iter() {
            if x.is_json_null() {
                continue;
            }
            for y in large.iter() {
                if !y.is_json_null() && x == y {
                    return Ok(true);
                }
            }
        }
        return Ok(false);
    }
    if goose_vector::eval_memory::is_active() {
        scratch
            .try_reserve_total(small.len().saturating_mul(size_of::<VariantRef<'_>>() * 2))
            .map_err(FunctionError::from_vector)?;
    }
    seen.clear();
    for x in small.iter() {
        if !x.is_json_null() {
            seen.insert(x);
        }
    }
    if seen.is_empty() {
        return Ok(false);
    }
    Ok(large.iter().any(|y| !y.is_json_null() && seen.contains(&y)))
}

/// `ARRAYS_OVERLAP(a, b)` -> `Boolean` (whether at least one common non-`null` element exists).
pub(crate) fn eval_arrays_overlap(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let a_vec = args[0];
    let b_vec = args[1];
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || a_vec.data_type() == DataType::Null
        || b_vec.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }

    let mut scratch = EvalScratchGuard::default();
    if a_vec.broadcast_value().is_some() && b_vec.broadcast_value().is_some() {
        if a_vec.is_null(0) || b_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        let Some(a) = strict_array_at(a_vec, 0, "ARRAYS_OVERLAP")? else {
            return Ok(Vector::new_null(DataType::Boolean, len));
        };
        let Some(b) = strict_array_at(b_vec, 0, "ARRAYS_OVERLAP")? else {
            return Ok(Vector::new_null(DataType::Boolean, len));
        };
        let mut seen = HashSet::new();
        let overlap = check_arrays_overlap(a, b, &mut seen, &mut scratch)?;
        return Ok(Vector::new_constant(ScalarValue::Boolean(overlap), len));
    }

    let mut vals = MutableBitmap::with_capacity(len);
    let mut nulls: Option<MutableBitmap> = None;
    let mut seen = HashSet::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || a_vec.is_null(row) || b_vec.is_null(row) {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        }
        let Some(a) = strict_array_at(a_vec, row, "ARRAYS_OVERLAP")? else {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        };
        let Some(b) = strict_array_at(b_vec, row, "ARRAYS_OVERLAP")? else {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        };
        vals.push(check_arrays_overlap(a, b, &mut seen, &mut scratch)?);
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: vals.freeze(),
        nulls: nulls.map(MutableBitmap::freeze),
    }))
}

fn parse_quantified_op(raw: &str) -> exn::Result<goose_ir::BinaryOp, FunctionError> {
    use goose_ir::BinaryOp;
    match raw {
        "=" => Ok(BinaryOp::Eq),
        "<>" | "!=" => Ok(BinaryOp::NotEq),
        "<" => Ok(BinaryOp::Lt),
        "<=" => Ok(BinaryOp::LtEq),
        ">" => Ok(BinaryOp::Gt),
        ">=" => Ok(BinaryOp::GtEq),
        other => exn::bail!(FunctionError::invalid_sql(format!(
            "Unsupported quantified array comparison operator '{other}'"
        ))),
    }
}

fn parse_quantifier_is_all(raw: &str) -> exn::Result<bool, FunctionError> {
    if raw.eq_ignore_ascii_case("ANY") || raw.eq_ignore_ascii_case("SOME") {
        Ok(false)
    } else if raw.eq_ignore_ascii_case("ALL") {
        Ok(true)
    } else {
        exn::bail!(FunctionError::invalid_sql(format!(
            "Unsupported array quantifier '{raw}'"
        )))
    }
}

fn variant_elem_to_scalar(
    elem: VariantRef<'_>,
    lhs_dt: &DataType,
) -> exn::Result<Option<ScalarValue>, FunctionError> {
    if matches!(elem, VariantRef::JsonNull) {
        return Ok(None);
    }
    if *lhs_dt == DataType::Variant {
        let mut vb = VariantBuilder::new();
        vb.add_value(elem).map_err(FunctionError::from_ir)?;
        return Ok(Some(ScalarValue::Variant(
            vb.finish().map_err(FunctionError::from_ir)?,
        )));
    }
    let scalar = match elem {
        VariantRef::JsonNull => unreachable!("handled above"),
        VariantRef::Boolean(b) => ScalarValue::Boolean(b),
        VariantRef::Int(n) => ScalarValue::Int64(n),
        VariantRef::UInt(u) => ScalarValue::UInt64(u),
        VariantRef::Float(f) => ScalarValue::Float64(f),
        VariantRef::Decimal(v, s) => ScalarValue::Decimal128(v, 38, s),
        VariantRef::Date32(d) => ScalarValue::Date32(d),
        VariantRef::TimestampMicros(ts) => ScalarValue::TimestampMicros(ts),
        VariantRef::String(s) => ScalarValue::Utf8(s.to_owned()),
        VariantRef::Binary(b) => ScalarValue::Binary(b.to_vec()),
        VariantRef::Array(_) | VariantRef::Object(_) => {
            let mut vb = VariantBuilder::new();
            vb.add_value(elem).map_err(FunctionError::from_ir)?;
            ScalarValue::Variant(vb.finish().map_err(FunctionError::from_ir)?)
        }
    };
    Ok(Some(scalar))
}

fn typed_probe_scalar(dt: &DataType) -> Option<ScalarValue> {
    Some(match dt {
        DataType::Null | DataType::Variant => return None,
        DataType::Boolean => ScalarValue::Boolean(false),
        DataType::Int8 => ScalarValue::Int8(0),
        DataType::Int16 => ScalarValue::Int16(0),
        DataType::Int32 => ScalarValue::Int32(0),
        DataType::Int64 => ScalarValue::Int64(0),
        DataType::UInt8 => ScalarValue::UInt8(0),
        DataType::UInt16 => ScalarValue::UInt16(0),
        DataType::UInt32 => ScalarValue::UInt32(0),
        DataType::UInt64 => ScalarValue::UInt64(0),
        DataType::Float32 => ScalarValue::Float32(0.0),
        DataType::Float64 => ScalarValue::Float64(0.0),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(0, *p, *s),
        DataType::Utf8 => ScalarValue::Utf8("1970-01-01".to_owned()),
        DataType::Binary => ScalarValue::Binary(Vec::new()),
        DataType::Date32 => ScalarValue::Date32(0),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(0),
        _ => return None,
    })
}

fn eval_quantified_const_elems(
    lhs_val: &ScalarValue,
    elems: &[Option<ScalarValue>],
    op: goose_ir::BinaryOp,
    is_all: bool,
) -> exn::Result<Option<bool>, FunctionError> {
    if elems.is_empty() {
        return Ok(Some(is_all));
    }
    if lhs_val.is_null() {
        return Ok(None);
    }
    let mut saw_null = false;
    let mut decided: Option<bool> = None;
    for elem in elems {
        let Some(rhs_val) = elem else {
            saw_null = true;
            continue;
        };
        let matched = crate::kernels::cmp_words::compare_constants(lhs_val, op, rhs_val)
            .map_err(|err| FunctionError::from_vector(err.into()))?;
        if decided.is_none() {
            if !is_all && matched {
                decided = Some(true);
            } else if is_all && !matched {
                decided = Some(false);
            }
        }
    }
    if let Some(b) = decided {
        Ok(Some(b))
    } else if saw_null {
        Ok(None)
    } else {
        Ok(Some(is_all))
    }
}

fn eval_quantified_streaming_array(
    lhs_val: &ScalarValue,
    lhs_dt: &DataType,
    lhs_probe: Option<&ScalarValue>,
    arr: ArrayRef<'_>,
    op: goose_ir::BinaryOp,
    is_all: bool,
) -> exn::Result<Option<bool>, FunctionError> {
    if arr.is_empty() {
        return Ok(Some(is_all));
    }
    let lhs_is_null = lhs_val.is_null();
    let mut saw_null = false;
    let mut decided: Option<bool> = None;
    for elem in arr.iter() {
        let Some(rhs_val) = variant_elem_to_scalar(elem, lhs_dt)? else {
            saw_null = true;
            continue;
        };
        if lhs_is_null {
            if let Some(probe) = lhs_probe {
                crate::kernels::cmp_words::compare_constants(probe, op, &rhs_val)
                    .map_err(|err| FunctionError::from_vector(err.into()))?;
            }
            continue;
        }
        let matched = crate::kernels::cmp_words::compare_constants(lhs_val, op, &rhs_val)
            .map_err(|err| FunctionError::from_vector(err.into()))?;
        if decided.is_none() {
            if !is_all && matched {
                decided = Some(true);
            } else if is_all && !matched {
                decided = Some(false);
            }
        }
    }
    if lhs_is_null {
        Ok(None)
    } else if let Some(b) = decided {
        Ok(Some(b))
    } else if saw_null {
        Ok(None)
    } else {
        Ok(Some(is_all))
    }
}

/// Evaluates SQL `<lhs> <op> ANY|SOME|ALL(<array_expr>)` with exact SQL 3VL semantics.
pub(crate) fn eval_quantified_array(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let [lhs_vec, arr_vec, op_vec, quant_vec] = args else {
        exn::bail!(FunctionError::invalid_sql(
            "Quantified array comparison requires 4 arguments"
        ));
    };
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    let const_meta = if op_vec.broadcast_value().is_some() && quant_vec.broadcast_value().is_some()
    {
        let Some(op_raw) = text_at(op_vec, 0)? else {
            exn::bail!(FunctionError::invalid_sql(
                "Quantified array comparison requires a non-null operator"
            ));
        };
        let Some(quant_raw) = text_at(quant_vec, 0)? else {
            exn::bail!(FunctionError::invalid_sql(
                "Quantified array comparison requires a non-null quantifier"
            ));
        };
        Some((
            parse_quantified_op(op_raw)?,
            parse_quantifier_is_all(quant_raw)?,
        ))
    } else {
        None
    };
    let lhs_dt = lhs_vec.data_type();
    let lhs_probe = typed_probe_scalar(&lhs_dt);

    // Decode and type-validate a constant array once under `EvalScratchGuard` so both constant-LHS
    // and streaming-LHS queries (such as `WHERE nspname = ANY(current_schemas(true))`) avoid
    // per-row decoding while preserving element-order-independent type errors.
    let mut const_scratch = EvalScratchGuard::default();
    let const_elems = if let Some((op, _)) = const_meta
        && arr_vec.broadcast_value().is_some()
    {
        if arr_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        let Some(arr) = strict_array_at(arr_vec, 0, "Quantified ANY/ALL")? else {
            return Ok(Vector::new_null(DataType::Boolean, len));
        };
        let mut decoded_bytes = arr
            .len()
            .saturating_mul(std::mem::size_of::<Option<ScalarValue>>());
        const_scratch
            .try_reserve_total(decoded_bytes)
            .map_err(FunctionError::from_vector)?;
        let mut decoded = Vec::with_capacity(arr.len());
        for elem in arr.iter() {
            let val = variant_elem_to_scalar(elem, &lhs_dt)?;
            if let Some(sv) = &val {
                let extra = match sv {
                    ScalarValue::Utf8(s) => s.len(),
                    ScalarValue::Binary(b) => b.len(),
                    ScalarValue::Variant(v) => v.as_bytes().len(),
                    _ => 0,
                };
                if extra > 0 {
                    decoded_bytes = decoded_bytes.saturating_add(extra);
                    const_scratch
                        .try_reserve_total(decoded_bytes)
                        .map_err(FunctionError::from_vector)?;
                }
                if let Some(probe) = &lhs_probe {
                    crate::kernels::cmp_words::compare_constants(probe, op, sv)
                        .map_err(|err| FunctionError::from_vector(err.into()))?;
                }
            }
            decoded.push(val);
        }
        Some(decoded)
    } else {
        None
    };

    if let Some((op, is_all)) = const_meta
        && let Some(elems) = &const_elems
        && lhs_vec.broadcast_value().is_some()
    {
        let lhs_val = lhs_vec.get_scalar(0);
        let result = eval_quantified_const_elems(&lhs_val, elems, op, is_all)?;
        let sv = result.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean);
        return Ok(Vector::new_constant(sv, len));
    }

    let mut vals = MutableBitmap::with_capacity(len);
    let mut nulls: Option<MutableBitmap> = None;
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        }
        let (op, is_all) = if let Some(meta) = const_meta {
            meta
        } else {
            let Some(op_raw) = text_at(op_vec, row)? else {
                exn::bail!(FunctionError::invalid_sql(
                    "Quantified array comparison requires a non-null operator"
                ));
            };
            let Some(quant_raw) = text_at(quant_vec, row)? else {
                exn::bail!(FunctionError::invalid_sql(
                    "Quantified array comparison requires a non-null quantifier"
                ));
            };
            (
                parse_quantified_op(op_raw)?,
                parse_quantifier_is_all(quant_raw)?,
            )
        };
        let outcome = if let Some(elems) = &const_elems {
            let lhs_val = lhs_vec.get_scalar(row);
            eval_quantified_const_elems(&lhs_val, elems, op, is_all)?
        } else if arr_vec.is_null(row) {
            None
        } else if let Some(arr) = strict_array_at(arr_vec, row, "Quantified ANY/ALL")? {
            let lhs_val = lhs_vec.get_scalar(row);
            eval_quantified_streaming_array(&lhs_val, &lhs_dt, lhs_probe.as_ref(), arr, op, is_all)?
        } else {
            None
        };
        match outcome {
            Some(b) => vals.push(b),
            None => {
                nulls
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
                vals.push(false);
            }
        }
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: vals.freeze(),
        nulls: nulls.map(MutableBitmap::freeze),
    }))
}
