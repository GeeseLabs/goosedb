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

//! Vectorized Variant subscripting, JSONPath navigation, and literal field-path extraction.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::variant::PathSegment;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantPath;
use goose_ir::variant::VariantRef;
use goose_ir::variant::json::json_path_leaf_with_scratch;
use goose_ir::variant::json::parse_json_paths_with_scratch;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::FunctionError;
use crate::kernels::variant_display_bytes;
use crate::kernels::variant_scratch_bytes;
use crate::variant::eval_parse_json;
use crate::variant::json_entries;
use crate::variant::text_at;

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
    struct TempEvalRelease(Option<usize>);
    impl Drop for TempEvalRelease {
        fn drop(&mut self) {
            if let Some(mark) = self.0 {
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
                goose_vector::eval_memory::release_eval_bytes(delta);
            }
        }
    }
    let constant = args.iter().all(|v| v.broadcast_value().is_some());
    let rows = if constant { 1 } else { len };
    let constant_temp = TempEvalRelease(constant.then(goose_vector::eval_memory::held_bytes));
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
        let scalar = result.get_scalar(0);
        let payload = text_at(&result, 0)?.map_or(0, str::len);
        drop(result);
        drop(constant_temp);
        let mask = active.and_then(SelectivityVector::bitmap);
        let base = Vector::new_constant(scalar, len);
        let broadcast = if mask.is_some_and(|m| !m.all_set() && m.any_set()) {
            base.cast_workspace(&DataType::Utf8, true)
        } else {
            0
        };
        let mut guard = EvalScratchGuard::default();
        if goose_vector::eval_memory::is_active() {
            guard
                .try_reserve_total(payload.saturating_add(broadcast))
                .map_err(FunctionError::from_vector)?;
        }
        let masked = base
            .with_active_rows(mask)
            .map_err(FunctionError::from_vector)?;
        guard.transfer_to_scope();
        return Ok(masked);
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
        let mark = goose_vector::eval_memory::held_bytes();
        let mask = active.and_then(SelectivityVector::bitmap);
        let base = constant_lookup(lookup(0), text, len)?;
        if goose_vector::eval_memory::is_active()
            && mask.is_some_and(|m| !m.all_set() && m.any_set())
        {
            let broadcast = base.cast_workspace(&base.data_type(), true);
            if broadcast > 0
                && let Err(err) = goose_vector::eval_memory::try_reserve_eval_bytes(broadcast)
            {
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
                goose_vector::eval_memory::release_eval_bytes(delta);
                return Err(FunctionError::from_vector(err));
            }
        }
        return base
            .with_active_rows(mask)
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
