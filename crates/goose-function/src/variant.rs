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

//! Vectorized semi-structured `Variant` & JSON scalar kernels.

pub(crate) mod array;
pub(crate) mod object;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilderExt;
use goose_ir::variant::PathSegment;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::json::json_path_leaf_with_scratch;
use goose_ir::variant::json::parse_json_paths_with_scratch;
use goose_ir::variant::parse_json;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::bitmap::combine_nulls;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::FunctionError;
use crate::kernels::variant_display_bytes;
use crate::kernels::variant_json_bytes;
use crate::kernels::variant_scratch_bytes;

pub(super) fn text_at(v: &Vector, row: usize) -> exn::Result<Option<&str>, FunctionError> {
    match v.decoded_row(row) {
        None => Ok(None),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i)) => {
            Ok(Some(views[i].as_str(buffers)))
        }
        Some(goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s))) => Ok(Some(s)),
        _ => exn::bail!(FunctionError::type_mismatch("Expected UTF-8 string")),
    }
}

pub(super) fn append_row_to_variant(
    arg: &Vector,
    row: usize,
    builder: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    match arg.decoded_row(row) {
        None => {
            builder.add_json_null();
            return Ok(());
        }
        Some(goose_vector::DecodedRow::Constant(v)) => builder.add_scalar(v),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i)) => {
            builder.add_string(views[i].as_str(buffers))
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, i)) => {
            builder.add_binary(views[i].0.as_bytes(buffers))
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i)) => {
            builder.add_value(slices[i].as_variant(arena.as_slice()))
        }
        Some(goose_vector::DecodedRow::Flat(flat, i)) => builder.add_scalar(&flat.get_scalar(i)),
    }
    .map_err(FunctionError::from_ir)?;
    Ok(())
}

/// Shared unary `Variant -> Variant` transform driver (handles empty/null/constant/active lanes
/// and per-row memory admission for `STRIP_NULL_VALUES`, `ARRAY_COMPACT`, `ARRAY_DISTINCT`, etc.).
pub(super) fn eval_unary_variant_transform<S>(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
    fn_name: &str,
    mut state: S,
    mut transform: impl FnMut(
        VariantRef<'_>,
        &mut VariantBuilder,
        &mut S,
        Option<&mut VariantVectorBuilder>,
    ) -> exn::Result<(), FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if let Some(value) = arg.broadcast_value() {
        if value.is_null() {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let ScalarValue::Variant(v) = value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{fn_name} expects Variant, got {}",
                value.data_type()
            )));
        };
        let mut vb = VariantBuilder::new();
        transform(v.as_ref(), &mut vb, &mut state, None)?;
        let out_v = vb.finish().map_err(FunctionError::from_ir)?;
        goose_vector::eval_memory::try_reserve_eval_bytes(out_v.as_bytes().len())
            .map_err(FunctionError::from_vector)?;
        return Ok(Vector::new_constant(ScalarValue::Variant(out_v), len));
    }
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(v) = arg.variant_at(row) else {
            out.append_null();
            continue;
        };
        vb.clear();
        transform(v, &mut vb, &mut state, Some(&mut out))?;
        out.try_append_builder(&mut vb)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

pub(crate) fn eval_map(
    keys: &Vector,
    values: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut output =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut builder = VariantBuilder::new();
    let mut scratch = String::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || keys.is_null(row) || values.is_null(row) {
            output.append_null();
            continue;
        }
        let (Some(VariantRef::Array(keys)), Some(VariantRef::Array(values))) =
            (keys.variant_at(row), values.variant_at(row))
        else {
            // The type checker admits any VARIANT; a non-array value is a data error.
            exn::bail!(FunctionError::invalid_sql(
                "MAP requires key and value arrays"
            ));
        };
        if keys.len() != values.len() {
            exn::bail!(FunctionError::invalid_sql(
                "MAP key and value arrays must have the same length"
            ));
        }
        output
            .try_reserve_row(
                VariantRef::Array(keys)
                    .encoded_size_upper_bound()
                    .saturating_add(VariantRef::Array(values).encoded_size_upper_bound()),
                keys.len().saturating_mul(2),
            )
            .map_err(FunctionError::from_vector)?;
        builder.clear();
        builder.begin_object();
        for (key, value) in keys.iter().zip(values.iter()) {
            let name = match key {
                VariantRef::Array(_) | VariantRef::Object(_) => None,
                _ => key.display_text(&mut scratch),
            }
            .ok_or_else(|| FunctionError::invalid_sql("MAP keys must be non-null scalars"))?;
            builder.add_string(name).map_err(FunctionError::from_ir)?;
            builder.add_value(value).map_err(FunctionError::from_ir)?;
        }
        if builder
            .end_object_with_key_count()
            .map_err(FunctionError::from_ir)?
            != keys.len()
        {
            exn::bail!(FunctionError::invalid_sql(
                "MAP contains duplicate object keys"
            ));
        }
        output
            .try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        output.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

pub(crate) fn eval_make_array(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        if goose_vector::eval_memory::is_active() {
            let payload = args.iter().fold(0usize, |bytes, arg| {
                bytes.saturating_add(arg.decoded_bytes_for(row..row + 1, None, 1))
            });
            out.try_reserve_row(payload, args.len())
                .map_err(FunctionError::from_vector)?;
        }
        builder.clear();
        builder.begin_array();
        for arg in args {
            append_row_to_variant(arg, row, &mut builder)?;
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

pub(crate) fn eval_string_split(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(SelectivityVector::is_empty_selection)
        || args.iter().any(|arg| arg.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|m| !m.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some((text, delimiter)) = text_at(args[0], row)?.zip(text_at(args[1], row)?) else {
            out.append_null();
            continue;
        };
        // Check the complete encoded length before any per-row admission.
        let (entries, payload) = if delimiter.is_empty() {
            (text.chars().count(), text.len())
        } else {
            let count = text.split(delimiter).count();
            (count, text.len() - (count - 1) * delimiter.len())
        };
        let encoded = 16usize
            .saturating_add(payload)
            .saturating_add(entries.saturating_mul(12));
        if encoded > crate::MAX_STRING_BYTES {
            exn::bail!(FunctionError::overflow(
                "STRING_SPLIT exceeds scalar array size limit"
            ));
        }
        out.try_reserve_row(payload, entries)
            .map_err(FunctionError::from_vector)?;
        builder.clear();
        builder.begin_array();
        let mut push = |part: &str| builder.add_string(part).map_err(FunctionError::from_ir);
        if delimiter.is_empty() {
            for ch in text.chars() {
                push(ch.encode_utf8(&mut [0; 4]))?;
            }
        } else {
            for part in text.split(delimiter) {
                push(part)?;
            }
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

pub(crate) fn eval_series(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
    inclusive: bool,
) -> exn::Result<Vector, FunctionError> {
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row))
            || args.iter().any(|arg| arg.is_null(row))
        {
            out.append_null();
            continue;
        }
        let integer = |v: &Vector| {
            v.get_scalar(row)
                .as_integer()
                .ok_or_else(|| FunctionError::type_mismatch("GENERATE_SERIES expects integers"))
        };
        let start = integer(args[0])?;
        let stop = integer(args[1])?;
        let step = args.get(2).map(|v| integer(v)).transpose()?.unwrap_or(1);
        if step == 0 {
            exn::bail!(FunctionError::invalid_sql(
                "GENERATE_SERIES step must be nonzero"
            ));
        }
        let count = if (step > 0 && stop >= start) || (step < 0 && stop <= start) {
            (stop - start).abs().div_euclid(step.abs())
                + i128::from(inclusive || (stop - start) % step != 0)
        } else {
            0
        };
        // Each signed integer needs up to eight payload bytes and an eight-byte entry.
        if count > ((crate::MAX_STRING_BYTES - 16) / 16) as i128 {
            exn::bail!(FunctionError::overflow(
                "GENERATE_SERIES exceeds scalar array size limit"
            ));
        }
        out.try_reserve_row(0, count as usize)
            .map_err(FunctionError::from_vector)?;
        builder.clear();
        builder.begin_array();
        for k in 0..count {
            let value = i64::try_from(start + k * step).map_err(|_| {
                FunctionError::overflow("GENERATE_SERIES value is out of range for BIGINT")
            })?;
            builder.add_i64(value);
        }
        builder.end_array().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut builder)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

// Count structural tokens outside strings even for malformed input. Numeric
// arrays can need many more bytes of entries than their JSON text occupies.
fn json_entries(s: &str) -> usize {
    let mut quoted = false;
    let mut escaped = false;
    let mut entries = 1;
    for byte in s.bytes() {
        if escaped {
            escaped = false;
        } else if quoted && byte == b'\\' {
            escaped = true;
        } else if byte == b'"' {
            quoted = !quoted;
        } else if !quoted && matches!(byte, b'[' | b'{' | b',' | b':') {
            entries += 1;
        }
    }
    entries
}

/// `PARSE_JSON(str)` (`strict = true`) and `TRY_PARSE_JSON(str)` (`strict = false`).
pub(crate) fn eval_parse_json(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    strict: bool,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if arg.data_type() == DataType::Variant {
        return arg
            .clone()
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if let Some(value) = arg.broadcast_value() {
        if value.is_null() {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let ScalarValue::Utf8(s) = value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "PARSE_JSON expects Utf8, got {}",
                value.data_type()
            )));
        };
        let mut scratch = EvalScratchGuard::default();
        if goose_vector::eval_memory::is_active() {
            scratch
                .try_reserve_total(VariantVectorBuilder::row_workspace(
                    s.len(),
                    json_entries(s),
                ))
                .map_err(FunctionError::from_vector)?;
        }
        return match parse_json(s) {
            Ok(v) => {
                goose_vector::eval_memory::try_reserve_eval_bytes(v.as_bytes().len())
                    .map_err(FunctionError::from_vector)?;
                Vector::new_constant(ScalarValue::Variant(v), len)
                    .with_active_rows(active.and_then(SelectivityVector::bitmap))
                    .map_err(FunctionError::from_vector)
            }
            Err(e) if strict => Err(FunctionError::from_ir(e).into()),
            Err(_) => Ok(Vector::new_null(DataType::Variant, len)),
        };
    }

    let flat = arg.to_flat();
    let FlatVector::Utf8 {
        views,
        buffers,
        nulls,
        ..
    } = &flat
    else {
        exn::bail!(FunctionError::type_mismatch(format!(
            "PARSE_JSON expects Utf8, got {}",
            flat.data_type()
        )));
    };
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut vb = VariantBuilder::new();
    for (i, view) in views.as_slice().iter().enumerate() {
        if active.is_some_and(|s| !s.is_selected(i)) || nulls.as_ref().is_some_and(|n| !n.is_set(i))
        {
            out.append_null();
            continue;
        }
        let s = view.as_str(buffers);
        if goose_vector::eval_memory::is_active() {
            out.try_reserve_row(s.len(), json_entries(s))
                .map_err(FunctionError::from_vector)?;
        }
        vb.clear();
        match parse_json_paths_with_scratch(s, &mut vb, None, &mut scratch) {
            Ok(()) => out
                .try_append_builder(&mut vb)
                .map_err(FunctionError::from_vector)?,
            Err(e) if strict => return Err(FunctionError::from_ir(e).into()),
            Err(_) => {
                vb.clear();
                out.append_null();
            }
        }
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

/// `TO_JSON(variant_or_scalar)` -> UTF-8 JSON text (`JsonNull` -> `"null"`, SQL `NULL` -> SQL
/// `NULL`).
pub(crate) fn eval_to_json(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let mut guard = EvalScratchGuard::default();
    let mut scratch = String::new();
    if let Vector::Constant(c) = arg {
        if c.value().is_null() {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        write_scalar_json(c.value(), &mut scratch, &mut guard)?;
        guard.transfer_to_scope();
        return Ok(Vector::new_constant(ScalarValue::Utf8(scratch), len));
    }
    let mut out = StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for i in 0..len {
        if active.is_some_and(|s| !s.is_selected(i)) {
            out.append_null();
            continue;
        }
        let Some(decoded) = arg.decoded_row(i) else {
            out.append_null();
            continue;
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, row) => {
                write_json(
                    slices[row].as_variant(arena.as_slice()),
                    &mut scratch,
                    &mut guard,
                )?;
            }
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, row) => {
                write_json(
                    VariantRef::String(views[row].as_str(buffers)),
                    &mut scratch,
                    &mut guard,
                )?;
            }
            goose_vector::DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, row) => {
                write_json(
                    VariantRef::Binary(views[row].0.as_bytes(buffers)),
                    &mut scratch,
                    &mut guard,
                )?;
            }
            goose_vector::DecodedRow::Constant(v) => {
                write_scalar_json(v, &mut scratch, &mut guard)?
            }
            goose_vector::DecodedRow::Flat(flat, row) => {
                write_scalar_json(&flat.get_scalar(row), &mut scratch, &mut guard)?
            }
        }
        out.try_append_str(&scratch)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

fn write_scalar_json(
    sv: &ScalarValue,
    scratch: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let converted;
    let value = match sv {
        ScalarValue::Variant(v) => v.as_ref(),
        ScalarValue::Utf8(s) => VariantRef::String(s),
        ScalarValue::Binary(b) => VariantRef::Binary(b),
        _ => {
            converted = sv
                .cast_to(&DataType::Variant)
                .map_err(FunctionError::from_ir)?;
            let ScalarValue::Variant(v) = &converted else {
                unreachable!()
            };
            v.as_ref()
        }
    };
    write_json(value, scratch, guard)
}

fn write_json(
    value: VariantRef<'_>,
    scratch: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    scratch.clear();
    if goose_vector::eval_memory::is_active() {
        let bytes = variant_json_bytes(value);
        guard
            .try_reserve_total(bytes)
            .map_err(FunctionError::from_vector)?;
        scratch.reserve_exact(bytes);
    }
    goose_ir::variant::write_variant_json(value, scratch);
    Ok(())
}

/// Numeric SQL subscripts are one-based. Negative bounds count back from the end.
pub(crate) fn eval_subscript(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let parsed;
    let src = if args[0].data_type() == DataType::Utf8 {
        parsed = eval_parse_json(args[0], active, true)?;
        &parsed
    } else {
        args[0]
    };
    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut builder = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(array) = src.variant_at(row).and_then(|v| v.as_array()) else {
            out.append_null();
            continue;
        };
        let n = array.len() as i128;
        let position = |arg: &Vector| {
            let index = match arg {
                Vector::Constant(c) => c.value().as_integer(),
                _ => arg.get_scalar(row).as_integer(),
            };
            index.map(|x| if x < 0 { n + x + 1 } else { x })
        };
        let Some(lo) = position(args[1]) else {
            out.append_null();
            continue;
        };
        if let Some(end) = args.get(2) {
            let Some(hi) = position(end) else {
                out.append_null();
                continue;
            };
            let range = (lo - 1).clamp(0, n)..hi.clamp(0, n);
            if goose_vector::eval_memory::is_active() {
                let payload = range.clone().fold(0usize, |bytes, index| {
                    bytes.saturating_add(
                        array
                            .get(index as usize)
                            .expect("bounded array index")
                            .encoded_size_upper_bound(),
                    )
                });
                out.try_reserve_row(payload, (range.end - range.start).max(0) as usize)
                    .map_err(FunctionError::from_vector)?;
            }
            builder.clear();
            builder.begin_array();
            for index in range {
                builder
                    .add_value(array.get(index as usize).expect("bounded array index"))
                    .map_err(FunctionError::from_ir)?;
            }
            builder.end_array().map_err(FunctionError::from_ir)?;
            out.try_append_builder(&mut builder)
                .map_err(FunctionError::from_vector)?;
        } else if let Some(value) = usize::try_from(lo - 1)
            .ok()
            .and_then(|i| array.get(i))
            .and_then(normalize_extracted)
        {
            out.try_reserve_row(value.encoded_size_upper_bound(), 1)
                .map_err(FunctionError::from_vector)?;
            builder.clear();
            builder.add_value(value).map_err(FunctionError::from_ir)?;
            out.try_append_builder(&mut builder)
                .map_err(FunctionError::from_vector)?;
        } else {
            out.append_null();
        }
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

#[inline]
fn normalize_extracted(value: VariantRef<'_>) -> Option<VariantRef<'_>> {
    (!value.is_json_null()).then_some(value)
}

enum LookupKey<'a> {
    ExactField(&'a str),
    Index(i64),
    ParsedPath(&'a VariantPath),
}

fn eval_path<'a>(cur: VariantRef<'a>, path: &VariantPath) -> Option<VariantRef<'a>> {
    eval_path_segments(cur, path.segments())
}

fn eval_path_segments<'a>(
    mut cur: VariantRef<'a>,
    segments: &[PathSegment],
) -> Option<VariantRef<'a>> {
    for seg in segments {
        cur = match seg {
            PathSegment::Field(k) => cur.get_field(k)?,
            PathSegment::Index(i) => cur.get_index(*i)?,
        };
    }
    normalize_extracted(cur)
}

/// Validates full JSON text per active row while materializing only the projected
/// leaf at `segments` instead of building a full-document `Variant` column.
fn eval_utf8_json_path(
    target: &Vector,
    segments: &[PathSegment],
    as_str: bool,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let out_dt = if as_str {
        DataType::Utf8
    } else {
        DataType::Variant
    };
    let prefix_len = segments
        .iter()
        .position(|seg| matches!(seg, PathSegment::Index(i) if *i < 0))
        .unwrap_or(segments.len());
    let (prefix, tail) = segments.split_at(prefix_len);

    let mut json_scratch = String::new();
    let mut vb = VariantBuilder::new();
    let mut bytes = Vec::new();
    if let Some(value) = target.broadcast_value() {
        if value.is_null() {
            return Ok(Vector::new_null(out_dt, len));
        }
        let ScalarValue::Utf8(s) = value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "Variant extraction expects Variant or Utf8, got {}",
                value.data_type()
            )));
        };
        let Some(leaf_json) = json_path_leaf_with_scratch(s, prefix, &mut json_scratch)
            .map_err(FunctionError::from_ir)?
        else {
            return Ok(Vector::new_null(out_dt, len));
        };
        let mut parse_guard = EvalScratchGuard::default();
        if goose_vector::eval_memory::is_active() {
            parse_guard
                .try_reserve_total(VariantVectorBuilder::row_workspace(
                    leaf_json.len(),
                    json_entries(leaf_json),
                ))
                .map_err(FunctionError::from_vector)?;
        }
        parse_json_paths_with_scratch(leaf_json, &mut vb, None, &mut json_scratch)
            .map_err(FunctionError::from_ir)?;
        vb.finish_append_to(&mut bytes)
            .map_err(FunctionError::from_ir)?;
        let found = eval_path_segments(VariantRef::from_trusted_bytes(&bytes), tail);
        return constant_lookup(found, as_str, len)?
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }

    if as_str {
        let mut out =
            StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
        let mut parse_guard = EvalScratchGuard::default();
        let mut format_guard = EvalScratchGuard::default();
        let mut fmt_scratch = String::new();
        for row in 0..len {
            if active.is_some_and(|s| !s.is_selected(row)) {
                out.append_null();
                continue;
            }
            let Some(text) = text_at(target, row)? else {
                out.append_null();
                continue;
            };
            let Some(leaf_json) = json_path_leaf_with_scratch(text, prefix, &mut json_scratch)
                .map_err(FunctionError::from_ir)?
            else {
                out.append_null();
                continue;
            };
            if goose_vector::eval_memory::is_active() {
                parse_guard
                    .try_reserve_total(VariantVectorBuilder::row_workspace(
                        leaf_json.len(),
                        json_entries(leaf_json),
                    ))
                    .map_err(FunctionError::from_vector)?;
            }
            vb.clear();
            bytes.clear();
            parse_json_paths_with_scratch(leaf_json, &mut vb, None, &mut json_scratch)
                .map_err(FunctionError::from_ir)?;
            vb.finish_append_to(&mut bytes)
                .map_err(FunctionError::from_ir)?;
            let found = eval_path_segments(VariantRef::from_trusted_bytes(&bytes), tail);
            if let Some(value) = found {
                admit_format(value, &mut fmt_scratch, &mut format_guard)?;
            }
            match found.and_then(|v| v.display_text(&mut fmt_scratch)) {
                Some(text) => out
                    .try_append_str(text)
                    .map_err(FunctionError::from_vector)?,
                None => out.append_null(),
            }
        }
        return Ok(Vector::Flat(out.finish()));
    }

    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut parse_guard = EvalScratchGuard::default();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(text) = text_at(target, row)? else {
            out.append_null();
            continue;
        };
        let Some(leaf_json) = json_path_leaf_with_scratch(text, prefix, &mut json_scratch)
            .map_err(FunctionError::from_ir)?
        else {
            out.append_null();
            continue;
        };
        if tail.is_empty() {
            if leaf_json.trim() == "null" {
                out.append_null();
                continue;
            }
            if goose_vector::eval_memory::is_active() {
                out.try_reserve_row(leaf_json.len(), json_entries(leaf_json))
                    .map_err(FunctionError::from_vector)?;
            }
            vb.clear();
            parse_json_paths_with_scratch(leaf_json, &mut vb, None, &mut json_scratch)
                .map_err(FunctionError::from_ir)?;
            out.try_append_builder(&mut vb)
                .map_err(FunctionError::from_vector)?;
        } else {
            if goose_vector::eval_memory::is_active() {
                parse_guard
                    .try_reserve_total(VariantVectorBuilder::row_workspace(
                        leaf_json.len(),
                        json_entries(leaf_json),
                    ))
                    .map_err(FunctionError::from_vector)?;
            }
            vb.clear();
            bytes.clear();
            parse_json_paths_with_scratch(leaf_json, &mut vb, None, &mut json_scratch)
                .map_err(FunctionError::from_ir)?;
            vb.finish_append_to(&mut bytes)
                .map_err(FunctionError::from_ir)?;
            match eval_path_segments(VariantRef::from_trusted_bytes(&bytes), tail) {
                Some(value) => {
                    out.try_reserve_row(value.encoded_size_upper_bound(), 1)
                        .map_err(FunctionError::from_vector)?;
                    vb.clear();
                    vb.add_value(value).map_err(FunctionError::from_ir)?;
                    out.try_append_builder(&mut vb)
                        .map_err(FunctionError::from_vector)?;
                }
                None => out.append_null(),
            }
        }
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

fn path_workspace(path: &str) -> exn::Result<EvalScratchGuard, FunctionError> {
    let mut guard = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active() {
        let mut segments = 1usize;
        let mut quote = None;
        let mut chars = path.bytes().peekable();
        while let Some(byte) = chars.next() {
            match quote {
                Some(_) if byte == b'\\' => {
                    chars.next();
                }
                Some(q) if byte == q => quote = None,
                None if byte == b'[' => {
                    segments += 1;
                    quote = chars.next_if(|&b| matches!(b, b'\'' | b'"'));
                }
                None if byte == b'.' => segments += 1,
                _ => {}
            }
        }
        // Include Vec growth and owned (possibly escaped) field names.
        guard
            .try_reserve_total(
                segments
                    .max(2)
                    .saturating_mul(2 * size_of::<PathSegment>())
                    .saturating_add(path.len().saturating_mul(2)),
            )
            .map_err(FunctionError::from_vector)?;
    }
    Ok(guard)
}

fn admit_format(
    value: VariantRef<'_>,
    scratch: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    if goose_vector::eval_memory::is_active() {
        let bytes = variant_scratch_bytes(value);
        if bytes > 0 {
            guard
                .try_reserve_total(bytes)
                .map_err(FunctionError::from_vector)?;
            scratch.clear();
            scratch.reserve_exact(bytes);
        }
    }
    Ok(())
}

/// Reads scalar JSON text or Variant values using a strict rooted path.
pub(crate) fn eval_json_extract_scalar(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    _out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|select| select.active_count() == 0)
        || args.iter().any(|arg| arg.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let mut parse_guard = EvalScratchGuard::default();
    let parse_text = match args[0].data_type() {
        DataType::Utf8 => true,
        DataType::Variant => false,
        _ => exn::bail!(FunctionError::type_mismatch(
            "JSON_EXTRACT_SCALAR expects JSON text or Variant"
        )),
    };
    let mut last_path = None::<(&str, VariantPath, EvalScratchGuard)>;
    let mut format_guard = EvalScratchGuard::default();
    let mut builder = VariantBuilder::new();
    let mut bytes = Vec::new();
    let mut scratch = String::new();
    let constant = args.iter().all(|v| v.broadcast_value().is_some());
    let rows = if constant { 1 } else { len };
    let mut out = StringViewBuilder::try_with_capacity(rows).map_err(FunctionError::from_vector)?;
    for row in 0..rows {
        if !constant && active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(path) = text_at(args[1], row)? else {
            out.append_null();
            continue;
        };
        let value = if parse_text {
            let Some(text) = text_at(args[0], row)? else {
                out.append_null();
                continue;
            };
            if goose_vector::eval_memory::is_active() {
                parse_guard
                    .try_reserve_total(VariantVectorBuilder::row_workspace(
                        text.len(),
                        json_entries(text),
                    ))
                    .map_err(FunctionError::from_vector)?;
            }
            builder.clear();
            bytes.clear();
            parse_json_paths_with_scratch(text, &mut builder, None, &mut scratch)
                .map_err(FunctionError::from_ir)?;
            builder
                .finish_append_to(&mut bytes)
                .map_err(FunctionError::from_ir)?;
            VariantRef::from_trusted_bytes(&bytes)
        } else {
            let Some(value) = args[0].variant_at(row) else {
                out.append_null();
                continue;
            };
            value
        };
        if last_path.as_ref().is_none_or(|(key, ..)| *key != path) {
            drop(last_path.take());
            let charge = path_workspace(path)?;
            last_path = Some((
                path,
                VariantPath::parse_strict_json_path(path).map_err(FunctionError::from_ir)?,
                charge,
            ));
        }
        let (_, parsed, _) = last_path.as_ref().expect("path cached");
        match eval_path(value, parsed) {
            None | Some(VariantRef::Object(_) | VariantRef::Array(_) | VariantRef::JsonNull) => {
                out.append_null()
            }
            Some(v) => {
                admit_format(v, &mut scratch, &mut format_guard)?;
                out.try_append_str(v.display_text(&mut scratch).expect("non-null scalar"))
                    .map_err(FunctionError::from_vector)?;
            }
        }
    }
    let result = Vector::Flat(out.finish());
    if constant {
        if let Some(text) = text_at(&result, 0)? {
            goose_vector::eval_memory::try_reserve_eval_bytes(text.len())
                .map_err(FunctionError::from_vector)?;
        }
        return Vector::new_constant(result.get_scalar(0), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    Ok(result)
}

fn eval_lookup<'a>(v: VariantRef<'a>, key: LookupKey<'_>) -> Option<VariantRef<'a>> {
    match key {
        LookupKey::ExactField(k) => v.get_field(k).and_then(normalize_extracted),
        LookupKey::Index(idx) => v.get_index(idx).and_then(normalize_extracted),
        LookupKey::ParsedPath(path) => eval_path(v, path),
    }
}

/// Evaluates `VARIANT_GET`, `VARIANT_GET_STR`, `VARIANT_GET_FIELD`, `VARIANT_GET_FIELD_STR`,
/// `JSON_EXTRACT`, and `JSON_EXTRACT_STRING`.
pub(crate) fn eval_variant_get(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    as_str: bool,
    exact_field: bool,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let out_dt = if as_str {
        DataType::Utf8
    } else {
        DataType::Variant
    };
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(out_dt, len));
    }
    let target = args[0];
    let key_vec = args[1];

    if target.data_type() == DataType::Null {
        return Ok(Vector::new_null(out_dt, len));
    }

    if target.data_type() == DataType::Utf8
        && let Some(key) = key_vec.broadcast_value()
    {
        match key {
            ScalarValue::Utf8(s) if exact_field => {
                let seg = [PathSegment::Field(s.clone())];
                return eval_utf8_json_path(target, &seg, as_str, active, len);
            }
            ScalarValue::Utf8(s) => {
                let _path_charge = path_workspace(s)?;
                if let Ok(parsed) = VariantPath::parse(s) {
                    return eval_utf8_json_path(target, parsed.segments(), as_str, active, len);
                }
            }
            ScalarValue::Int32(i) => {
                let seg = [PathSegment::Index(i64::from(*i))];
                return eval_utf8_json_path(target, &seg, as_str, active, len);
            }
            ScalarValue::Int64(i) => {
                let seg = [PathSegment::Index(*i)];
                return eval_utf8_json_path(target, &seg, as_str, active, len);
            }
            _ => {}
        }
    }

    let src = variant_input(target, active)?;
    let src = src.as_ref();

    if key_vec.data_type() == DataType::Null {
        return Ok(Vector::new_null(out_dt, len));
    }

    // Classify constant key once per batch; parse JSONPath lazily on the first active
    // non-null source row so NULL/masked inputs stay layout-invariant with dynamic keys.
    enum ConstKey<'a> {
        Null,
        ExactField(&'a str),
        Index(i64),
        Path(&'a str),
    }

    let const_key = if let Some(key) = key_vec.broadcast_value() {
        Some(if key.is_null() {
            ConstKey::Null
        } else {
            match key {
                ScalarValue::Utf8(s) => {
                    if exact_field {
                        ConstKey::ExactField(s)
                    } else {
                        ConstKey::Path(s)
                    }
                }
                ScalarValue::Int32(i) => ConstKey::Index(i64::from(*i)),
                ScalarValue::Int64(i) => ConstKey::Index(*i),
                other => exn::bail!(FunctionError::type_mismatch(format!(
                    "Variant key must be Utf8 or integer, got {}",
                    other.data_type()
                ))),
            }
        })
    } else {
        None
    };

    if matches!(const_key, Some(ConstKey::Null)) {
        return Ok(Vector::new_null(out_dt, len));
    }

    // Constant-source + constant-key fast path.
    if let (Some(value), Some(ck)) = (src.broadcast_value(), &const_key) {
        if value.is_null() {
            return Ok(Vector::new_null(out_dt, len));
        }
        let ScalarValue::Variant(vv) = value else {
            unreachable!()
        };
        let found = match ck {
            ConstKey::Null => None,
            ConstKey::ExactField(k) => eval_lookup(vv.as_ref(), LookupKey::ExactField(k)),
            ConstKey::Index(i) => eval_lookup(vv.as_ref(), LookupKey::Index(*i)),
            ConstKey::Path(s) => {
                let _path_charge = path_workspace(s)?;
                let parsed = VariantPath::parse(s).map_err(FunctionError::from_ir)?;
                eval_lookup(vv.as_ref(), LookupKey::ParsedPath(&parsed))
            }
        };
        return constant_lookup(found, as_str, len);
    }

    let mut parsed_const_path: Option<(VariantPath, EvalScratchGuard)> = None;
    let lookup = |i: usize| {
        if active.is_some_and(|s| !s.is_selected(i)) {
            return Ok(None);
        }
        let Some(value) = src.variant_at(i) else {
            return Ok(None);
        };
        Ok(match &const_key {
            Some(ConstKey::ExactField(k)) => eval_lookup(value, LookupKey::ExactField(k)),
            Some(ConstKey::Index(idx)) => eval_lookup(value, LookupKey::Index(*idx)),
            Some(ConstKey::Path(s)) => {
                if parsed_const_path.is_none() {
                    let charge = path_workspace(s)?;
                    let parsed = VariantPath::parse(s).map_err(FunctionError::from_ir)?;
                    parsed_const_path = Some((parsed, charge));
                }
                let (parsed, _) = parsed_const_path.as_ref().expect("parsed path");
                eval_lookup(value, LookupKey::ParsedPath(parsed))
            }
            Some(ConstKey::Null) => None,
            None => return lookup_dynamic(value, key_vec, i, exact_field),
        })
    };

    collect_lookup(len, as_str, lookup)
}

fn constant_lookup(
    found: Option<VariantRef<'_>>,
    text: bool,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if goose_vector::eval_memory::is_active()
        && let Some(v) = found
    {
        let bytes = if text {
            variant_display_bytes(v)
        } else {
            v.encoded_size_upper_bound()
        };
        goose_vector::eval_memory::try_reserve_eval_bytes(bytes)
            .map_err(FunctionError::from_vector)?;
        if text && !matches!(v, VariantRef::String(_) | VariantRef::JsonNull) {
            let mut output = String::with_capacity(bytes);
            v.display_text(&mut output).expect("non-null display value");
            return Ok(Vector::new_constant(ScalarValue::Utf8(output), len));
        }
    }
    let value = if text {
        found
            .and_then(|v| v.to_display_string())
            .map(ScalarValue::Utf8)
            .unwrap_or(ScalarValue::Null(DataType::Utf8))
    } else {
        found
            .map(|v| ScalarValue::Variant(v.to_owned()))
            .unwrap_or(ScalarValue::Null(DataType::Variant))
    };
    Ok(Vector::new_constant(value, len))
}

fn variant_input<'a>(
    src: &'a Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<std::borrow::Cow<'a, Vector>, FunctionError> {
    match src.data_type() {
        DataType::Variant | DataType::Null => Ok(std::borrow::Cow::Borrowed(src)),
        DataType::Utf8 => Ok(std::borrow::Cow::Owned(eval_parse_json(src, active, true)?)),
        dt => exn::bail!(FunctionError::type_mismatch(format!(
            "Variant extraction expects Variant or Utf8, got {dt}"
        ))),
    }
}

/// Walk all literal field names within the input arena and materialize only the final value.
pub fn eval_variant_field_path(
    src: &Vector,
    fields: &[impl AsRef<str>],
    text: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = src.len();
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return constant_lookup(None, text, len);
    }
    if src.data_type() == DataType::Utf8 {
        let segments: Vec<_> = fields
            .iter()
            .map(|field| PathSegment::Field(field.as_ref().to_owned()))
            .collect();
        return eval_utf8_json_path(src, &segments, text, active, len);
    }
    let src = variant_input(src, active)?;
    let src = src.as_ref();
    let lookup = |row| {
        src.variant_at(row)
            .and_then(|root| {
                fields
                    .iter()
                    .try_fold(root, |v, key| v.get_field(key.as_ref()))
            })
            .and_then(normalize_extracted)
    };
    if src.broadcast_value().is_some() {
        return constant_lookup(lookup(0), text, len)?
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    collect_lookup(len, text, |i| {
        Ok(if active.is_none_or(|s| s.is_selected(i)) {
            lookup(i)
        } else {
            None
        })
    })
}

fn collect_lookup<'a>(
    len: usize,
    as_str: bool,
    mut lookup: impl FnMut(usize) -> exn::Result<Option<VariantRef<'a>>, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    if as_str {
        let mut out =
            StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
        let mut scratch = String::new();
        let mut guard = EvalScratchGuard::default();
        for i in 0..len {
            let found = lookup(i)?;
            if let Some(value) = found {
                admit_format(value, &mut scratch, &mut guard)?;
            }
            match found.and_then(|v| v.display_text(&mut scratch)) {
                Some(text) => out
                    .try_append_str(text)
                    .map_err(FunctionError::from_vector)?,
                None => out.append_null(),
            }
        }
        Ok(Vector::Flat(out.finish()))
    } else {
        let mut out =
            VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
        let mut vb = VariantBuilder::new();
        for i in 0..len {
            match lookup(i)? {
                Some(v) => {
                    out.try_reserve_row(v.encoded_size_upper_bound(), 1)
                        .map_err(FunctionError::from_vector)?;
                    vb.clear();
                    vb.add_value(v).map_err(FunctionError::from_ir)?;
                    out.try_append_builder(&mut vb)
                        .map_err(FunctionError::from_vector)?;
                }
                None => out.append_null(),
            }
        }
        Ok(Vector::Flat(
            out.try_finish().map_err(FunctionError::from_vector)?,
        ))
    }
}

fn lookup_dynamic<'a>(
    vref: VariantRef<'a>,
    key: &Vector,
    row: usize,
    exact_field: bool,
) -> exn::Result<Option<VariantRef<'a>>, FunctionError> {
    if key.is_null(row) {
        return Ok(None);
    }
    match key.data_type() {
        DataType::Utf8 => {
            let Some(s) = text_at(key, row)? else {
                return Ok(None);
            };
            if exact_field {
                Ok(eval_lookup(vref, LookupKey::ExactField(s)))
            } else {
                let _charge = path_workspace(s)?;
                let path = VariantPath::parse(s).map_err(FunctionError::from_ir)?;
                Ok(eval_lookup(vref, LookupKey::ParsedPath(&path)))
            }
        }
        DataType::Int32 | DataType::Int64 => Ok(match key.get_scalar(row) {
            ScalarValue::Int32(i) => vref.get_index(i64::from(i)).and_then(normalize_extracted),
            ScalarValue::Int64(i) => vref.get_index(i).and_then(normalize_extracted),
            _ => None,
        }),
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "Variant key must be Utf8 or integer, got {other}"
        ))),
    }
}

enum VariantSource<'a> {
    Const(&'a goose_ir::VariantValue),
    Flat(FlatVector),
}

fn prepare_variant_unary<'a>(
    arg: &'a Vector,
    active: Option<&SelectivityVector>,
    out_dt: &DataType,
    fn_name: &str,
) -> exn::Result<Result<VariantSource<'a>, Vector>, FunctionError> {
    let len = arg.len();
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Err(Vector::new_null(out_dt.clone(), len)));
    }
    if let Some(value) = arg.broadcast_value() {
        if value.is_null() {
            return Ok(Err(Vector::new_null(out_dt.clone(), len)));
        }
        let ScalarValue::Variant(v) = value else {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{fn_name} expects Variant, got {}",
                value.data_type()
            )));
        };
        return Ok(Ok(VariantSource::Const(v)));
    }
    let flat = arg.to_flat();
    if !matches!(flat, FlatVector::Variant { .. }) {
        exn::bail!(FunctionError::type_mismatch(format!(
            "{fn_name} expects Variant, got {}",
            flat.data_type()
        )));
    }
    Ok(Ok(VariantSource::Flat(flat)))
}

/// `VARIANT_TYPEOF(v)` -> UTF-8 runtime type tag name.
pub(crate) fn eval_variant_typeof(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Utf8, "VARIANT_TYPEOF")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => Ok(Vector::new_constant(
            ScalarValue::Utf8(v.as_ref().type_name().to_string()),
            len,
        )),
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut out =
                StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    out.append_null();
                } else {
                    out.try_append_str(slice.as_variant(arena_s).type_name())
                        .map_err(FunctionError::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

/// `ARRAY_LENGTH(v)` -> `Int64` element count for Variant arrays, SQL `NULL` otherwise.
pub(crate) fn eval_array_length(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Int64, "ARRAY_LENGTH")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => {
            let scalar = match v.as_ref() {
                VariantRef::Array(a) => ScalarValue::Int64(a.len() as i64),
                _ => ScalarValue::Null(DataType::Int64),
            };
            Ok(Vector::new_constant(scalar, len))
        }
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut out_nulls = None;
            let values = AlignedBuffer::from_fn(len, |i| {
                if active.is_none_or(|s| s.is_selected(i))
                    && nulls.as_ref().is_none_or(|n| n.is_set(i))
                    && let VariantRef::Array(a) = slices[i].as_variant(arena_s)
                {
                    return a.len() as i64;
                }
                out_nulls
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(i);
                0
            });
            Ok(Vector::Flat(FlatVector::Int64 {
                values,
                nulls: out_nulls.map(MutableBitmap::freeze),
            }))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

fn build_object_keys_array<'a>(
    keys: impl IntoIterator<Item = &'a str>,
    vb: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    vb.clear();
    vb.begin_array();
    for k in keys {
        vb.add_string(k).map_err(FunctionError::from_ir)?;
    }
    vb.end_array().map_err(FunctionError::from_ir)?;
    Ok(())
}

/// `OBJECT_KEYS(v)` -> `Variant` array of sorted UTF-8 object keys, SQL `NULL` for non-objects.
pub(crate) fn eval_object_keys(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Variant, "OBJECT_KEYS")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => {
            let scalar = match v.as_ref() {
                VariantRef::Object(obj) => {
                    let mut scratch = EvalScratchGuard::default();
                    scratch
                        .try_reserve_total(VariantVectorBuilder::row_workspace(
                            obj.iter().map(|(k, _)| k.len()).sum(),
                            obj.len(),
                        ))
                        .map_err(FunctionError::from_vector)?;
                    let mut vb = VariantBuilder::new();
                    build_object_keys_array(obj.iter().map(|(k, _)| k), &mut vb)?;
                    let value = vb.finish().map_err(FunctionError::from_ir)?;
                    goose_vector::eval_memory::try_reserve_eval_bytes(value.as_bytes().len())
                        .map_err(FunctionError::from_vector)?;
                    ScalarValue::Variant(value)
                }
                _ => ScalarValue::Null(DataType::Variant),
            };
            Ok(Vector::new_constant(scalar, len))
        }
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let mut out =
                VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
            let mut vb = VariantBuilder::new();
            for (i, slice) in slices.as_slice().iter().enumerate() {
                if active.is_some_and(|s| !s.is_selected(i))
                    || nulls.as_ref().is_some_and(|n| !n.is_set(i))
                {
                    out.append_null();
                } else if let VariantRef::Object(obj) = slice.as_variant(arena_s) {
                    if goose_vector::eval_memory::is_active() {
                        out.try_reserve_row(obj.iter().map(|(k, _)| k.len()).sum(), obj.len())
                            .map_err(FunctionError::from_vector)?;
                    }
                    build_object_keys_array(obj.iter().map(|(k, _)| k), &mut vb)?;
                    out.try_append_builder(&mut vb)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    out.append_null();
                }
            }
            Ok(Vector::Flat(
                out.try_finish().map_err(FunctionError::from_vector)?,
            ))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}

/// `IS_NULL_VALUE(v)` -> `true` for JSON `null` (`VariantRef::JsonNull`), `false` for non-null
/// Variant values, SQL `NULL` for SQL `NULL`.
pub(crate) fn eval_is_null_value(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    let src = match prepare_variant_unary(arg, active, &DataType::Boolean, "IS_NULL_VALUE")? {
        Ok(src) => src,
        Err(v) => return Ok(v),
    };
    match src {
        VariantSource::Const(v) => Ok(Vector::new_constant(
            ScalarValue::Boolean(v.as_ref().is_json_null()),
            len,
        )),
        VariantSource::Flat(FlatVector::Variant {
            slices,
            arena,
            nulls,
        }) => {
            let arena_s = arena.as_slice();
            let nulls = combine_nulls(nulls.as_ref(), active.and_then(SelectivityVector::bitmap));
            let mut vals = MutableBitmap::with_capacity(len);
            for (i, slice) in slices.as_slice().iter().enumerate() {
                vals.push(
                    nulls.as_ref().is_none_or(|valid| valid.is_set(i))
                        && slice.as_variant(arena_s).is_json_null(),
                );
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls,
            }))
        }
        VariantSource::Flat(_) => unreachable!(),
    }
}
