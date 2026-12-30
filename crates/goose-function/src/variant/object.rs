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

//! Vectorized Variant object construction, path editing, null stripping, and JSON validation.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::variant::PathSegment;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::validate_json;
use goose_ir::variant::validate_json_with_scratch;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use stacksafe::stacksafe;

use crate::error::FunctionError;
use crate::variant::append_row_to_variant;
use crate::variant::eval_unary_variant_transform;
use crate::variant::text_at;

fn parse_strict_path(raw: &str) -> exn::Result<VariantPath, FunctionError> {
    VariantPath::parse_strict_json_path(raw)
        .map_err(|_| FunctionError::invalid_sql(format!("Invalid JSON path '{raw}'")).into())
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

/// Shared sequential path-edit driver for `JSON_SET` and `JSON_REMOVE` (handles constant-path
/// caching, null/active short-circuiting, double-buffering across edits, and constant folding).
fn eval_json_path_edits(
    target: &Vector,
    path_vecs: &[&Vector],
    all_constant: bool,
    active: Option<&SelectivityVector>,
    len: usize,
    parse_path: impl Fn(&str) -> exn::Result<VariantPath, FunctionError>,
    mut apply_step: impl FnMut(
        usize,
        usize,
        VariantRef<'_>,
        &VariantPath,
        &mut VariantBuilder,
    ) -> exn::Result<usize, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    let num_steps = path_vecs.len();
    let mut const_paths: Vec<Option<Option<VariantPath>>> = vec![None; num_steps];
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
        for (step_idx, path_vec) in path_vecs.iter().enumerate() {
            let parsed_dynamic;
            let path = if path_vec.broadcast_value().is_some() {
                if const_paths[step_idx].is_none() {
                    let parsed = match text_at(path_vec, 0)? {
                        Some(raw) => Some(parse_path(raw)?),
                        None => None,
                    };
                    const_paths[step_idx] = Some(parsed);
                }
                const_paths[step_idx]
                    .as_ref()
                    .and_then(|o| o.as_ref())
                    .expect("non-null path checked above")
            } else {
                let raw = text_at(path_vec, row)?.expect("non-null path checked above");
                parsed_dynamic = parse_path(raw)?;
                &parsed_dynamic
            };

            let cur_ref = if cur_in_buf {
                VariantRef::from_trusted_bytes(&cur_buf)
            } else {
                root
            };
            vb.clear();
            let extra_bytes = apply_step(step_idx, row, cur_ref, path, &mut vb)?;
            if step_idx + 1 == num_steps {
                if goose_vector::eval_memory::is_active() {
                    out.try_reserve_row(
                        cur_ref
                            .encoded_size_upper_bound()
                            .saturating_add(extra_bytes),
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
    let (pair_chunks, _) = args[1..].as_chunks::<2>();
    if target.data_type() == DataType::Null
        || pair_chunks
            .iter()
            .any(|[p, _]| p.data_type() == DataType::Null)
    {
        return Ok(Vector::new_null(DataType::Variant, len));
    }

    let path_vecs: Vec<&Vector> = pair_chunks.iter().map(|[p, _]| *p).collect();
    let all_constant = args.iter().all(|a| a.broadcast_value().is_some());
    let mut val_vb = VariantBuilder::new();
    let mut val_buf = Vec::new();
    eval_json_path_edits(
        target,
        &path_vecs,
        all_constant,
        active,
        len,
        parse_strict_path,
        |step_idx, row, cur_ref, path, vb| {
            let val_vec = pair_chunks[step_idx][1];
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
            write_json_set(cur_ref, path.segments(), new_val, vb)?;
            let key_bytes: usize = path
                .segments()
                .iter()
                .map(|s| match s {
                    PathSegment::Field(k) => k.len().saturating_add(16),
                    PathSegment::Index(_) => 8,
                })
                .sum();
            Ok(new_val.encoded_size_upper_bound().saturating_add(key_bytes))
        },
    )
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
    let all_constant = args.iter().all(|a| a.broadcast_value().is_some());
    eval_json_path_edits(
        target,
        path_vecs,
        all_constant,
        active,
        len,
        parse_remove_path,
        |_, _, cur_ref, path, vb| {
            write_json_remove(cur_ref, path.segments(), vb)?;
            Ok(0)
        },
    )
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
    eval_unary_variant_transform(
        arg,
        active,
        len,
        "STRIP_NULL_VALUES",
        (),
        |v, vb, (), out| {
            if let Some(out) = out
                && goose_vector::eval_memory::is_active()
            {
                out.try_reserve_row(v.encoded_size_upper_bound(), 1)
                    .map_err(FunctionError::from_vector)?;
            }
            write_strip_nulls(v, vb)
        },
    )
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
    }))
}
