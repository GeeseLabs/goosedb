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

//! Vectorized Variant object construction/editing/validation and Variant array scalar kernels.

use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilderExt;
use goose_ir::variant::ArrayRef;
use goose_ir::variant::PathSegment;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::validate_json;
use goose_ir::variant::validate_json_with_scratch;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use stacksafe::stacksafe;

use crate::error::FunctionError;

fn text_at(v: &Vector, row: usize) -> exn::Result<Option<&str>, FunctionError> {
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

fn strict_array_at<'a>(
    v: &'a Vector,
    row: usize,
    fn_name: &str,
) -> exn::Result<Option<ArrayRef<'a>>, FunctionError> {
    match v.variant_at(row) {
        None => Ok(None),
        Some(VariantRef::Array(arr)) => Ok(Some(arr)),
        Some(other) => exn::bail!(FunctionError::type_mismatch(format!(
            "{fn_name} expects a Variant array, got {}",
            other.type_name()
        ))),
    }
}

fn parse_strict_path(raw: &str) -> exn::Result<VariantPath, FunctionError> {
    VariantPath::parse_strict_json_path(raw)
        .map_err(|_| FunctionError::invalid_sql(format!("Invalid JSON path '{raw}'")).into())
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

/// `JSON_OBJECT(k1, v1, ...)` -> `Variant` object.
pub(crate) fn eval_json_object(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if !args.len().is_multiple_of(2) {
        exn::bail!(FunctionError::invalid_sql(
            "JSON_OBJECT requires an even number of arguments (key, value pairs)"
        ));
    }
    if args.is_empty() {
        let mut vb = VariantBuilder::with_capacity(16);
        vb.begin_object();
        vb.end_object().map_err(FunctionError::from_ir)?;
        let value = vb.finish().map_err(FunctionError::from_ir)?;
        goose_vector::eval_memory::try_reserve_eval_bytes(value.as_bytes().len())
            .map_err(FunctionError::from_vector)?;
        return Ok(Vector::new_constant(ScalarValue::Variant(value), len));
    }
    if args.iter().all(|a| a.broadcast_value().is_some()) {
        let mut vb = VariantBuilder::new();
        vb.begin_object();
        for [k_vec, v_vec] in args.as_chunks::<2>().0 {
            let Some(key) = text_at(k_vec, 0)? else {
                exn::bail!(FunctionError::invalid_sql("JSON_OBJECT key cannot be NULL"));
            };
            vb.add_string(key).map_err(FunctionError::from_ir)?;
            append_row_to_variant(v_vec, 0, &mut vb)?;
        }
        vb.end_object().map_err(FunctionError::from_ir)?;
        let value = vb.finish().map_err(FunctionError::from_ir)?;
        goose_vector::eval_memory::try_reserve_eval_bytes(value.as_bytes().len())
            .map_err(FunctionError::from_vector)?;
        return Ok(Vector::new_constant(ScalarValue::Variant(value), len));
    }

    let mut out =
        VariantVectorBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) {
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
        vb.clear();
        vb.begin_object();
        for [k_vec, v_vec] in args.as_chunks::<2>().0 {
            let Some(key) = text_at(k_vec, row)? else {
                exn::bail!(FunctionError::invalid_sql("JSON_OBJECT key cannot be NULL"));
            };
            vb.add_string(key).map_err(FunctionError::from_ir)?;
            append_row_to_variant(v_vec, row, &mut vb)?;
        }
        vb.end_object().map_err(FunctionError::from_ir)?;
        out.try_append_builder(&mut vb)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

#[stacksafe]
fn write_json_set(
    cur: VariantRef<'_>,
    segments: &[PathSegment],
    new_val: VariantRef<'_>,
    vb: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    let Some((first, rest)) = segments.split_first() else {
        return vb
            .add_value(new_val)
            .map_err(|e| FunctionError::from_ir(e).into());
    };
    match first {
        PathSegment::Field(key) => {
            let VariantRef::Object(obj) = cur else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            if rest.is_empty() {
                vb.begin_object();
                for (k, v) in obj.iter() {
                    if k != key.as_str() {
                        vb.add_string(k).map_err(FunctionError::from_ir)?;
                        vb.add_value(v).map_err(FunctionError::from_ir)?;
                    }
                }
                vb.add_string(key).map_err(FunctionError::from_ir)?;
                vb.add_value(new_val).map_err(FunctionError::from_ir)?;
                vb.end_object().map_err(FunctionError::from_ir)?;
                Ok(())
            } else if obj.contains_key(key) {
                vb.begin_object();
                for (k, v) in obj.iter() {
                    vb.add_string(k).map_err(FunctionError::from_ir)?;
                    if k == key.as_str() {
                        write_json_set(v, rest, new_val, vb)?;
                    } else {
                        vb.add_value(v).map_err(FunctionError::from_ir)?;
                    }
                }
                vb.end_object().map_err(FunctionError::from_ir)?;
                Ok(())
            } else {
                vb.add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into())
            }
        }
        PathSegment::Index(idx) => {
            let VariantRef::Array(arr) = cur else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            let Ok(target_i) = usize::try_from(*idx) else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            if target_i >= arr.len() {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            }
            vb.begin_array();
            for (i, elem) in arr.iter().enumerate() {
                if i == target_i {
                    if rest.is_empty() {
                        vb.add_value(new_val).map_err(FunctionError::from_ir)?;
                    } else {
                        write_json_set(elem, rest, new_val, vb)?;
                    }
                } else {
                    vb.add_value(elem).map_err(FunctionError::from_ir)?;
                }
            }
            vb.end_array().map_err(FunctionError::from_ir)?;
            Ok(())
        }
    }
}

#[stacksafe]
fn write_json_remove(
    cur: VariantRef<'_>,
    segments: &[PathSegment],
    vb: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    let Some((first, rest)) = segments.split_first() else {
        return vb
            .add_value(cur)
            .map_err(|e| FunctionError::from_ir(e).into());
    };
    match first {
        PathSegment::Field(key) => {
            let VariantRef::Object(obj) = cur else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            if !obj.contains_key(key) {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            }
            vb.begin_object();
            for (k, v) in obj.iter() {
                if k == key.as_str() {
                    if !rest.is_empty() {
                        vb.add_string(k).map_err(FunctionError::from_ir)?;
                        write_json_remove(v, rest, vb)?;
                    }
                } else {
                    vb.add_string(k).map_err(FunctionError::from_ir)?;
                    vb.add_value(v).map_err(FunctionError::from_ir)?;
                }
            }
            vb.end_object().map_err(FunctionError::from_ir)?;
            Ok(())
        }
        PathSegment::Index(idx) => {
            let VariantRef::Array(arr) = cur else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            let Ok(target_i) = usize::try_from(*idx) else {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            };
            if target_i >= arr.len() {
                return vb
                    .add_value(cur)
                    .map_err(|e| FunctionError::from_ir(e).into());
            }
            vb.begin_array();
            for (i, elem) in arr.iter().enumerate() {
                if i == target_i {
                    if !rest.is_empty() {
                        write_json_remove(elem, rest, vb)?;
                    }
                } else {
                    vb.add_value(elem).map_err(FunctionError::from_ir)?;
                }
            }
            vb.end_array().map_err(FunctionError::from_ir)?;
            Ok(())
        }
    }
}

/// `JSON_SET(v, path, val[, path2, val2, ...])` -> `Variant`.
pub(crate) fn eval_json_set(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if args.len() < 3 || args.len().is_multiple_of(2) {
        exn::bail!(FunctionError::invalid_sql(
            "JSON_SET requires a target Variant followed by (path, value) pairs"
        ));
    }
    let target = args[0];
    let pairs = &args[1..];
    let (pair_chunks, _) = pairs.as_chunks::<2>();
    if target.data_type() == DataType::Null
        || pair_chunks
            .iter()
            .any(|[p, _]| p.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }

    let num_pairs = pair_chunks.len();
    let mut const_paths: Vec<Option<Option<VariantPath>>> = vec![None; num_pairs];
    let all_constant = args.iter().all(|a| a.broadcast_value().is_some());
    let rows = if all_constant { 1 } else { len };

    let mut out =
        VariantVectorBuilder::try_with_capacity(rows).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    let mut val_vb = VariantBuilder::new();
    let mut val_buf = Vec::new();
    let mut cur_buf = Vec::new();
    let mut next_buf = Vec::new();

    for row in 0..rows {
        if !all_constant && active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(root) = target.variant_at(row) else {
            out.append_null();
            continue;
        };
        if pair_chunks.iter().any(|[p, _]| p.is_null(row)) {
            out.append_null();
            continue;
        }

        let mut cur_in_buf = false;
        for (pair_idx, [path_vec, val_vec]) in pair_chunks.iter().enumerate() {
            let parsed_dynamic;
            let path = if path_vec.broadcast_value().is_some() {
                if const_paths[pair_idx].is_none() {
                    let parsed = match text_at(path_vec, 0)? {
                        Some(raw) => Some(parse_strict_path(raw)?),
                        None => None,
                    };
                    const_paths[pair_idx] = Some(parsed);
                }
                const_paths[pair_idx]
                    .as_ref()
                    .and_then(|o| o.as_ref())
                    .expect("non-null path checked above")
            } else {
                let raw = text_at(path_vec, row)?.expect("non-null path checked above");
                parsed_dynamic = parse_strict_path(raw)?;
                &parsed_dynamic
            };

            let new_val = if val_vec.is_null(row) {
                VariantRef::JsonNull
            } else if val_vec.data_type() == DataType::Variant {
                val_vec.variant_at(row).unwrap_or(VariantRef::JsonNull)
            } else {
                val_vb.clear();
                val_buf.clear();
                append_row_to_variant(val_vec, row, &mut val_vb)?;
                val_vb
                    .finish_append_to(&mut val_buf)
                    .map_err(FunctionError::from_ir)?;
                VariantRef::from_trusted_bytes(&val_buf)
            };

            let cur_ref = if cur_in_buf {
                VariantRef::from_trusted_bytes(&cur_buf)
            } else {
                root
            };
            vb.clear();
            write_json_set(cur_ref, path.segments(), new_val, &mut vb)?;
            if pair_idx + 1 == num_pairs {
                if goose_vector::eval_memory::is_active() {
                    let key_bytes: usize = path
                        .segments()
                        .iter()
                        .map(|s| match s {
                            PathSegment::Field(k) => k.len().saturating_add(16),
                            PathSegment::Index(_) => 8,
                        })
                        .sum();
                    out.try_reserve_row(
                        cur_ref
                            .encoded_size_upper_bound()
                            .saturating_add(new_val.encoded_size_upper_bound())
                            .saturating_add(key_bytes),
                        1,
                    )
                    .map_err(FunctionError::from_vector)?;
                }
                out.try_append_builder(&mut vb)
                    .map_err(FunctionError::from_vector)?;
            } else {
                next_buf.clear();
                vb.finish_append_to(&mut next_buf)
                    .map_err(FunctionError::from_ir)?;
                std::mem::swap(&mut cur_buf, &mut next_buf);
                cur_in_buf = true;
            }
        }
    }

    let flat = out.try_finish().map_err(FunctionError::from_vector)?;
    if all_constant {
        let scalar = flat.get_scalar(0);
        if let ScalarValue::Variant(v) = &scalar {
            goose_vector::eval_memory::try_reserve_eval_bytes(v.as_bytes().len())
                .map_err(FunctionError::from_vector)?;
        }
        return Ok(Vector::new_constant(scalar, len));
    }
    Ok(Vector::Flat(flat))
}

/// `JSON_REMOVE(v, path[, path2, ...])` -> `Variant`.
pub(crate) fn eval_json_remove(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if args.len() < 2 {
        exn::bail!(FunctionError::invalid_sql(
            "JSON_REMOVE requires a target Variant and at least one path"
        ));
    }
    let target = args[0];
    let path_vecs = &args[1..];
    if target.data_type() == DataType::Null
        || path_vecs.iter().any(|p| p.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }

    let parse_remove_path = |raw: &str| -> exn::Result<VariantPath, FunctionError> {
        let path = parse_strict_path(raw)?;
        if path.segments().is_empty() {
            exn::bail!(FunctionError::invalid_sql(
                "JSON_REMOVE cannot remove the root path '$'"
            ));
        }
        Ok(path)
    };

    let mut const_paths: Vec<Option<Option<VariantPath>>> = vec![None; path_vecs.len()];
    let all_constant = args.iter().all(|a| a.broadcast_value().is_some());
    let rows = if all_constant { 1 } else { len };

    let mut out =
        VariantVectorBuilder::try_with_capacity(rows).map_err(FunctionError::from_vector)?;
    let mut vb = VariantBuilder::new();
    let mut cur_buf = Vec::new();
    let mut next_buf = Vec::new();

    for row in 0..rows {
        if !all_constant && active.is_some_and(|s| !s.is_selected(row)) {
            out.append_null();
            continue;
        }
        let Some(root) = target.variant_at(row) else {
            out.append_null();
            continue;
        };
        if path_vecs.iter().any(|p| p.is_null(row)) {
            out.append_null();
            continue;
        }

        let mut cur_in_buf = false;
        for (idx, pvec) in path_vecs.iter().enumerate() {
            let parsed_dynamic;
            let path = if pvec.broadcast_value().is_some() {
                if const_paths[idx].is_none() {
                    let parsed = match text_at(pvec, 0)? {
                        Some(raw) => Some(parse_remove_path(raw)?),
                        None => None,
                    };
                    const_paths[idx] = Some(parsed);
                }
                const_paths[idx]
                    .as_ref()
                    .and_then(|o| o.as_ref())
                    .expect("non-null path checked above")
            } else {
                let raw = text_at(pvec, row)?.expect("non-null path checked above");
                parsed_dynamic = parse_remove_path(raw)?;
                &parsed_dynamic
            };

            let cur_ref = if cur_in_buf {
                VariantRef::from_trusted_bytes(&cur_buf)
            } else {
                root
            };
            vb.clear();
            write_json_remove(cur_ref, path.segments(), &mut vb)?;
            if idx + 1 == path_vecs.len() {
                if goose_vector::eval_memory::is_active() {
                    out.try_reserve_row(cur_ref.encoded_size_upper_bound(), 1)
                        .map_err(FunctionError::from_vector)?;
                }
                out.try_append_builder(&mut vb)
                    .map_err(FunctionError::from_vector)?;
            } else {
                next_buf.clear();
                vb.finish_append_to(&mut next_buf)
                    .map_err(FunctionError::from_ir)?;
                std::mem::swap(&mut cur_buf, &mut next_buf);
                cur_in_buf = true;
            }
        }
    }

    let flat = out.try_finish().map_err(FunctionError::from_vector)?;
    if all_constant {
        let scalar = flat.get_scalar(0);
        if let ScalarValue::Variant(v) = &scalar {
            goose_vector::eval_memory::try_reserve_eval_bytes(v.as_bytes().len())
                .map_err(FunctionError::from_vector)?;
        }
        return Ok(Vector::new_constant(scalar, len));
    }
    Ok(Vector::Flat(flat))
}

#[stacksafe]
fn write_strip_nulls(
    val: VariantRef<'_>,
    vb: &mut VariantBuilder,
) -> exn::Result<(), FunctionError> {
    match val {
        VariantRef::Object(obj) => {
            vb.begin_object();
            for (k, v) in obj.iter() {
                if !v.is_json_null() {
                    vb.add_string(k).map_err(FunctionError::from_ir)?;
                    write_strip_nulls(v, vb)?;
                }
            }
            vb.end_object().map_err(FunctionError::from_ir)?;
            Ok(())
        }
        VariantRef::Array(arr) => {
            vb.begin_array();
            for elem in arr.iter() {
                write_strip_nulls(elem, vb)?;
            }
            vb.end_array().map_err(FunctionError::from_ir)?;
            Ok(())
        }
        other => vb
            .add_value(other)
            .map_err(|e| FunctionError::from_ir(e).into()),
    }
}

/// `STRIP_NULL_VALUES(v)` -> recursively removes JSON `null` fields from Variant objects.
pub(crate) fn eval_strip_null_values(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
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
                "STRIP_NULL_VALUES expects Variant, got {}",
                value.data_type()
            )));
        };
        let mut vb = VariantBuilder::new();
        write_strip_nulls(v.as_ref(), &mut vb)?;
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
        if goose_vector::eval_memory::is_active() {
            out.try_reserve_row(v.encoded_size_upper_bound(), 1)
                .map_err(FunctionError::from_vector)?;
        }
        vb.clear();
        write_strip_nulls(v, &mut vb)?;
        out.try_append_builder(&mut vb)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(
        out.try_finish().map_err(FunctionError::from_vector)?,
    ))
}

/// `JSON_VALID(x)` -> `Boolean`.
pub(crate) fn eval_json_valid(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    if let Some(value) = arg.broadcast_value() {
        if value.is_null() {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        let valid = match value {
            ScalarValue::Variant(_) => true,
            ScalarValue::Utf8(s) => validate_json(s),
            other => exn::bail!(FunctionError::type_mismatch(format!(
                "JSON_VALID expects VARCHAR or VARIANT, got {}",
                other.data_type()
            ))),
        };
        return Ok(Vector::new_constant(ScalarValue::Boolean(valid), len));
    }

    let mut vals = MutableBitmap::with_capacity(len);
    let mut nulls: Option<MutableBitmap> = None;
    let mut scratch = String::new();
    match arg.data_type() {
        DataType::Variant => {
            for row in 0..len {
                if active.is_some_and(|s| !s.is_selected(row)) || arg.is_null(row) {
                    nulls
                        .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                        .unset(row);
                    vals.push(false);
                } else {
                    vals.push(true);
                }
            }
        }
        DataType::Utf8 => {
            for row in 0..len {
                if active.is_some_and(|s| !s.is_selected(row)) {
                    nulls
                        .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                        .unset(row);
                    vals.push(false);
                    continue;
                }
                match text_at(arg, row)? {
                    Some(s) => vals.push(validate_json_with_scratch(s, &mut scratch)),
                    None => {
                        nulls
                            .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                            .unset(row);
                        vals.push(false);
                    }
                }
            }
        }
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "JSON_VALID expects VARCHAR or VARIANT, got {other}"
        ))),
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: vals.freeze(),
        nulls: nulls.map(MutableBitmap::freeze),
        len,
    }))
}

/// `ARRAY_CONTAINS(arr, val)` -> `Boolean`.
pub(crate) fn eval_array_contains(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let arr_vec = args[0];
    let val_vec = args[1];
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
        || val_vec.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Boolean, len));
    }
    let mut vb = VariantBuilder::new();
    let mut needle_buf = Vec::new();
    if arr_vec.broadcast_value().is_some() && val_vec.broadcast_value().is_some() {
        if arr_vec.is_null(0) || val_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        let Some(arr) = strict_array_at(arr_vec, 0, "ARRAY_CONTAINS")? else {
            return Ok(Vector::new_null(DataType::Boolean, len));
        };
        let Some(needle) = encode_needle(val_vec, 0, &mut vb, &mut needle_buf)? else {
            return Ok(Vector::new_null(DataType::Boolean, len));
        };
        let found = arr.iter().any(|e| e == needle);
        return Ok(Vector::new_constant(ScalarValue::Boolean(found), len));
    }

    let const_needle_buf = if val_vec.broadcast_value().is_some() {
        if val_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Boolean, len));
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

    let mut vals = MutableBitmap::with_capacity(len);
    let mut nulls: Option<MutableBitmap> = None;
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row))
            || arr_vec.is_null(row)
            || val_vec.is_null(row)
        {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        }
        let Some(arr) = strict_array_at(arr_vec, row, "ARRAY_CONTAINS")? else {
            nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            vals.push(false);
            continue;
        };
        let needle = match &const_needle_buf {
            Some(buf) if val_vec.data_type() == DataType::Variant => {
                val_vec.variant_at(0).expect("non-null constant variant")
            }
            Some(buf) => VariantRef::from_trusted_bytes(buf),
            None => encode_needle(val_vec, row, &mut vb, &mut needle_buf)?
                .expect("non-null val checked above"),
        };
        vals.push(arr.iter().any(|e| e == needle));
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: vals.freeze(),
        nulls: nulls.map(MutableBitmap::freeze),
        len,
    }))
}

/// `ARRAY_POSITION(arr, val)` -> 1-based `Int64` position, or `NULL` when absent.
pub(crate) fn eval_array_position(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let arr_vec = args[0];
    let val_vec = args[1];
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arr_vec.data_type() == DataType::Null
        || val_vec.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Int64, len));
    }
    let mut vb = VariantBuilder::new();
    let mut needle_buf = Vec::new();
    if arr_vec.broadcast_value().is_some() && val_vec.broadcast_value().is_some() {
        if arr_vec.is_null(0) || val_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Int64, len));
        }
        let Some(arr) = strict_array_at(arr_vec, 0, "ARRAY_POSITION")? else {
            return Ok(Vector::new_null(DataType::Int64, len));
        };
        let Some(needle) = encode_needle(val_vec, 0, &mut vb, &mut needle_buf)? else {
            return Ok(Vector::new_null(DataType::Int64, len));
        };
        let scalar = match arr.iter().position(|e| e == needle) {
            Some(idx) => ScalarValue::Int64((idx + 1) as i64),
            None => ScalarValue::Null(DataType::Int64),
        };
        return Ok(Vector::new_constant(scalar, len));
    }

    let const_needle_buf = if val_vec.broadcast_value().is_some() {
        if val_vec.is_null(0) {
            return Ok(Vector::new_null(DataType::Int64, len));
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

    let mut out_vals = Vec::with_capacity(len);
    let mut out_nulls: Option<MutableBitmap> = None;
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row))
            || arr_vec.is_null(row)
            || val_vec.is_null(row)
        {
            out_nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            out_vals.push(0);
            continue;
        }
        let Some(arr) = strict_array_at(arr_vec, row, "ARRAY_POSITION")? else {
            out_nulls
                .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                .unset(row);
            out_vals.push(0);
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
        match arr.iter().position(|e| e == needle) {
            Some(idx) => out_vals.push((idx + 1) as i64),
            None => {
                out_nulls
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
                out_vals.push(0);
            }
        }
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
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if arg.broadcast_value().is_some() {
        if arg.is_null(0) {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let Some(arr) = strict_array_at(arg, 0, "ARRAY_COMPACT")? else {
            return Ok(Vector::new_null(DataType::Variant, len));
        };
        let mut vb = VariantBuilder::new();
        vb.begin_array();
        for elem in arr.iter() {
            if !elem.is_json_null() {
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
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || arg.is_null(row) {
            out.append_null();
            continue;
        }
        let arr = strict_array_at(arg, row, "ARRAY_COMPACT")?.expect("non-null checked above");
        if goose_vector::eval_memory::is_active() {
            out.try_reserve_row(VariantRef::Array(arr).encoded_size_upper_bound(), arr.len())
                .map_err(FunctionError::from_vector)?;
        }
        vb.clear();
        vb.begin_array();
        for elem in arr.iter() {
            if !elem.is_json_null() {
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

/// `ARRAY_DISTINCT(arr)` -> deduplicates elements preserving first-occurrence order.
pub(crate) fn eval_array_distinct(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || arg.data_type() == DataType::Null
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }
    if arg.broadcast_value().is_some() {
        if arg.is_null(0) {
            return Ok(Vector::new_null(DataType::Variant, len));
        }
        let Some(arr) = strict_array_at(arg, 0, "ARRAY_DISTINCT")? else {
            return Ok(Vector::new_null(DataType::Variant, len));
        };
        let mut scratch = EvalScratchGuard::default();
        if goose_vector::eval_memory::is_active() {
            scratch
                .try_reserve_total(arr.len().saturating_mul(size_of::<VariantRef<'_>>() * 2))
                .map_err(FunctionError::from_vector)?;
        }
        let mut seen: HashSet<VariantRef<'_>> = HashSet::with_capacity(arr.len());
        let mut vb = VariantBuilder::new();
        vb.begin_array();
        for elem in arr.iter() {
            if seen.insert(elem) {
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
    let mut scratch = EvalScratchGuard::default();
    let mut seen: HashSet<VariantRef<'_>> = HashSet::new();
    for row in 0..len {
        if active.is_some_and(|s| !s.is_selected(row)) || arg.is_null(row) {
            out.append_null();
            continue;
        }
        let arr = strict_array_at(arg, row, "ARRAY_DISTINCT")?.expect("non-null checked above");
        if goose_vector::eval_memory::is_active() {
            scratch
                .try_reserve_total(arr.len().saturating_mul(size_of::<VariantRef<'_>>() * 2))
                .map_err(FunctionError::from_vector)?;
            out.try_reserve_row(VariantRef::Array(arr).encoded_size_upper_bound(), arr.len())
                .map_err(FunctionError::from_vector)?;
        }
        seen.clear();
        vb.clear();
        vb.begin_array();
        for elem in arr.iter() {
            if seen.insert(elem) {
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
        len,
    }))
}
