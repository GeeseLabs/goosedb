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

//! Vectorized Variant container constructors (`MAP`, `ARRAY`, `STRING_SPLIT`, `GENERATE_SERIES`).

use goose_ir::DataType;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantRef;
use goose_vector::SelectivityVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::FunctionError;
use crate::variant::append_row_to_variant;
use crate::variant::text_at;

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
