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
mod construct;
mod extract;
pub(crate) mod object;

pub(crate) use construct::eval_make_array;
pub(crate) use construct::eval_map;
pub(crate) use construct::eval_series;
pub(crate) use construct::eval_string_split;
pub(crate) use extract::eval_json_extract_scalar;
pub(crate) use extract::eval_subscript;
pub use extract::eval_variant_field_path;
pub(crate) use extract::eval_variant_get;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilderExt;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantRef;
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
use crate::kernels::variant_json_bytes;

pub(crate) fn text_at(v: &Vector, row: usize) -> exn::Result<Option<&str>, FunctionError> {
    match v.decoded_row(row) {
        None => Ok(None),
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i)) => {
            Ok(Some(views[i].as_str(buffers)))
        }
        Some(goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s))) => Ok(Some(s)),
        _ => exn::bail!(FunctionError::type_mismatch("Expected UTF-8 string")),
    }
}

pub(crate) fn append_row_to_variant(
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
pub(crate) fn eval_unary_variant_transform<S>(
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

// Count structural tokens outside strings even for malformed input. Numeric
// arrays can need many more bytes of entries than their JSON text occupies.
pub(crate) fn json_entries(s: &str) -> usize {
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
