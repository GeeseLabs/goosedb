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

use std::fmt::Write as _;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_ir::decimal;
use goose_ir::types::float_to_bool;
use goose_ir::types::parse_cast_bool;
use goose_ir::types::parse_int_text;
use goose_ir::types::parse_iso_timestamp_micros;
use goose_ir::types::rounded_integer;
use goose_ir::types::write_date32;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::MutableBitmap;
use goose_vector::bitmap::SelectivityVector;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::eval_memory::EvalScratchGuard;
use goose_vector::vector::BinaryViewBuilder;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringViewBuilder;
use goose_vector::vector::VariantVectorBuilder;
use goose_vector::vector::Vector;

use crate::error::FunctionError;
use crate::kernels::decimal_arith::decimal_magnitude_bound;
use crate::kernels::variant_display_bytes;
use crate::kernels::variant_scratch_bytes;
use crate::temporal::MICROS_PER_DAY;

#[derive(Clone, Copy)]
enum CastValue<'a> {
    Integer(i128),
    Boolean(bool),
    Float32(f32),
    Float64(f64),
    Decimal(i128, i8),
    Utf8(&'a str),
    Binary(&'a [u8]),
    Date32(i32),
    TimestampMicros(i64),
    Variant(VariantRef<'a>),
}

fn cast_lanes(
    flat: &FlatVector,
    mut visit: impl FnMut(Option<CastValue<'_>>) -> exn::Result<(), VectorError>,
) -> exn::Result<(), VectorError> {
    let valid = flat.nulls();
    macro_rules! lanes {
        ($rows:expr, |$row:ident| $value:expr) => {
            for $row in 0..$rows {
                if valid.is_none_or(|n| n.is_set($row)) {
                    visit(Some($value))?;
                } else {
                    visit(None)?;
                }
            }
        };
    }
    macro_rules! ints {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Integer(i128::from(values[i])));
                })+
                FlatVector::Boolean { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Boolean(values.is_set(i)));
                }
                FlatVector::Float32 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Float32(values[i]));
                }
                FlatVector::Float64 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Float64(values[i]));
                }
                FlatVector::Decimal128 { values, scale, .. } => {
                    lanes!(values.len(), |i| CastValue::Decimal(values[i], *scale));
                }
                FlatVector::Date32 { values, .. } => {
                    lanes!(values.len(), |i| CastValue::Date32(values[i]));
                }
                FlatVector::TimestampMicros { values, .. } => {
                    lanes!(values.len(), |i| CastValue::TimestampMicros(values[i]));
                }
                FlatVector::Utf8 { views, buffers, .. } => {
                    lanes!(views.len(), |i| CastValue::Utf8(views[i].try_as_str(buffers)?));
                }
                FlatVector::Binary { views, buffers, .. } => {
                    lanes!(views.len(), |i| CastValue::Binary(views[i].0.as_bytes(buffers)));
                }
                FlatVector::Variant { slices, arena, .. } => {
                    lanes!(slices.len(), |i| CastValue::Variant(slices[i].as_variant(arena.as_slice())));
                }
            }
        };
    }
    ints!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    Ok(())
}

fn on_cast_lane<T>(
    value: Option<CastValue<'_>>,
    try_mode: bool,
    convert: impl FnOnce(CastValue<'_>) -> exn::Result<Option<T>, VectorError>,
) -> exn::Result<Option<T>, VectorError> {
    match value.map(convert).transpose() {
        Ok(value) => Ok(value.flatten()),
        Err(error) if try_mode && error.code.is_try_recoverable() => Ok(None),
        Err(error) => Err(error),
    }
}

fn cast_primitives<T: Default + Copy + Send + Sync + 'static>(
    flat: &FlatVector,
    try_mode: bool,
    mut convert: impl FnMut(CastValue<'_>) -> exn::Result<Option<T>, VectorError>,
) -> exn::Result<(goose_vector::AlignedBuffer<T>, Option<Bitmap>), VectorError> {
    let mut out = MutableBuffer::with_capacity(flat.len());
    let mut validity = MutableBitmap::with_capacity(flat.len());
    let mut has_null = false;
    cast_lanes(flat, |value| {
        let value = on_cast_lane(value, try_mode, &mut convert)?;
        has_null |= value.is_none();
        validity.push(value.is_some());
        out.push(value.unwrap_or_default());
        Ok(())
    })?;
    Ok((out.freeze(), has_null.then(|| validity.freeze())))
}

/// When every value of the integer type fits, scaling cannot overflow even in
/// the physical slots hidden by the validity mask.
fn widen_decimal(flat: &FlatVector, source: &DataType, p: u8, s: i8) -> Option<FlatVector> {
    if !source.is_integer() || decimal::parts(source)?.0 > p - s as u8 {
        return None;
    }
    let factor = 10i128.pow(s as u32);
    let mut out = MutableBuffer::zeroed(flat.len());
    fn scale<T: Copy + Into<i128>>(input: &[T], factor: i128, output: &mut [i128]) {
        for (&value, slot) in input.iter().zip(output) {
            *slot = value.into() * factor;
        }
    }
    macro_rules! integers {
        ($($variant:ident),+) => {
            match flat {
                $(FlatVector::$variant { values, .. } => scale(values, factor, &mut out),)+
                _ => return None,
            }
        };
    }
    integers!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    Some(FlatVector::Decimal128 {
        values: out.freeze(),
        precision: p,
        scale: s,
        nulls: flat.nulls().cloned(),
    })
}

fn unsupported(source: &DataType, target: &DataType) -> VectorError {
    VectorError::type_mismatch(format!("Unsupported cast from {source:?} to {target:?}"))
}

fn parse_int<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    text: &str,
    target: &DataType,
) -> Result<T, VectorError> {
    parse_int_text(text, || format!("Cannot cast Utf8 '{text}' to {target}"))
        .map_err(VectorError::from)
}

fn to_integer(
    value: CastValue<'_>,
    source: &DataType,
    target: &DataType,
) -> Result<i128, VectorError> {
    match value {
        CastValue::Integer(value) => Ok(value),
        CastValue::Boolean(value) => Ok(i128::from(value)),
        CastValue::Float32(value) => {
            rounded_integer(f64::from(value), target).map_err(VectorError::from)
        }
        CastValue::Float64(value) => rounded_integer(value, target).map_err(VectorError::from),
        CastValue::Decimal(value, scale) => {
            decimal::rescale(value, scale, 0).map_err(VectorError::from)
        }
        CastValue::Date32(value) if matches!(target, DataType::Int32 | DataType::Int64) => {
            Ok(i128::from(value))
        }
        CastValue::TimestampMicros(value) if *target == DataType::Int64 => Ok(i128::from(value)),
        _ => Err(unsupported(source, target)),
    }
}

fn format_value(value: CastValue<'_>, scratch: &mut String) {
    scratch.clear();
    let formatted = match value {
        CastValue::Integer(value) => write!(scratch, "{value}"),
        CastValue::Boolean(value) => write!(scratch, "{value}"),
        CastValue::Float32(value) => write!(scratch, "{value}"),
        CastValue::Float64(value) => write!(scratch, "{value}"),
        CastValue::Decimal(value, scale) => decimal::write_decimal(value, scale, scratch),
        CastValue::Date32(value) => write_date32(value, scratch),
        CastValue::TimestampMicros(value) => goose_ir::write_timestamp_micros(value, scratch),
        _ => unreachable!("formatted primitive cast input"),
    };
    formatted.expect("write to String");
}

/// Casts selected lanes, producing SQL NULL for inactive lanes and for failed TRY_CAST lanes.
pub fn cast_vector_with_active(
    vec: &Vector,
    active: Option<&Bitmap>,
    target: &DataType,
    try_mode: bool,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if let Some(mask) = active
        && mask.len() != len
    {
        exn::bail!(VectorError::internal(format!(
            "CAST selection has {} rows for an input of length {len}",
            mask.len()
        )));
    }
    if let DataType::Decimal(precision, scale) = target {
        decimal::decimal_type((*precision).into(), (*scale).into()).map_err(VectorError::from)?;
    }
    let source = vec.data_type();
    if source == *target {
        return vec.clone().with_active_rows(active);
    }
    if !goose_ir::is_cast_supported(&source, target) {
        exn::bail!(unsupported(&source, target));
    }
    if len == 0
        || *target == DataType::Null
        || source == DataType::Null
        || active.is_some_and(|mask| !mask.any_set())
    {
        return Ok(Vector::new_null(target.clone(), len));
    }
    if let Vector::Constant(constant) = vec {
        let mut scratch = EvalScratchGuard::default();
        let active_mem = goose_vector::eval_memory::is_active();
        let value = if active_mem
            && let (ScalarValue::Variant(v), DataType::Utf8) = (constant.value(), target)
        {
            let vref = v.as_ref();
            if matches!(vref, VariantRef::JsonNull) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                let bytes = variant_display_bytes(vref);
                scratch.try_reserve_total(bytes)?;
                if let VariantRef::String(s) = vref {
                    ScalarValue::Utf8(s.to_owned())
                } else {
                    let mut output = String::with_capacity(bytes);
                    vref.display_text(&mut output)
                        .expect("non-null display value");
                    ScalarValue::Utf8(output)
                }
            }
        } else {
            if active_mem {
                let work = match (constant.value(), target) {
                    (ScalarValue::Utf8(s), DataType::Variant) => {
                        VariantVectorBuilder::row_workspace(s.len(), 1)
                    }
                    (ScalarValue::Binary(b), DataType::Variant) => {
                        VariantVectorBuilder::row_workspace(b.len(), 1)
                    }
                    (ScalarValue::Utf8(s), DataType::Binary) => s.len(),
                    (ScalarValue::Binary(b), DataType::Utf8) => b.len(),
                    (ScalarValue::Variant(v), DataType::Binary) => v.as_bytes().len(),
                    _ => 0,
                };
                if work > 0 {
                    scratch.try_reserve_total(work)?;
                }
            }
            match constant.value().cast_to(target) {
                Ok(value) => value,
                Err(error) if try_mode && error.code().is_try_recoverable() => {
                    ScalarValue::Null(target.clone())
                }
                Err(error) => return Err(VectorError::from(error).into()),
            }
        };
        if value.is_null() {
            return Ok(Vector::new_null(target.clone(), len));
        }
        let base = Vector::new_constant(value, len);
        if active_mem {
            let retained = match base.broadcast_value() {
                Some(ScalarValue::Utf8(s)) => s.len(),
                Some(ScalarValue::Binary(b)) => b.len(),
                Some(ScalarValue::Variant(v)) => v.as_bytes().len(),
                _ => 0,
            };
            let broadcast = if active.is_some_and(|m| !m.all_set() && m.any_set()) {
                base.cast_workspace(target, true)
            } else {
                0
            };
            scratch.try_resize(retained.saturating_add(broadcast))?;
        }
        let masked = base.with_active_rows(active)?;
        scratch.transfer_to_scope();
        return Ok(masked);
    }
    let mut retry = EvalScratchGuard::default();
    if let Vector::Dictionary(dict) = vec
        && dict.values.len() < len
    {
        // Only represented, selected codes may raise a conversion error.
        let (valid, used) = dict.active_codes(active);
        if !used.any_set() {
            return Ok(Vector::new_null(target.clone(), len));
        }
        // On failure the ordinary path reports the first failing input row,
        // which need not have the first failing dictionary code.
        let mark = goose_vector::eval_memory::held_bytes();
        let values_vec = dict.values.to_vector();
        match cast_vector_with_active(&values_vec, Some(&used), target, try_mode) {
            Ok(values) => {
                return Vector::from_dictionary(dict.indices.clone(), values, valid);
            }
            Err(err) if !err.code.is_try_recoverable() => return Err(err),
            Err(_) => {
                let now = goose_vector::eval_memory::held_bytes();
                goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                drop((valid, used));
                if goose_vector::eval_memory::is_active() {
                    // The entry workspace remains reserved by the caller. The
                    // same mask merge is needed on both paths.
                    retry.try_reserve_total(
                        vec.dense_cast_workspace(target)
                            .saturating_sub(vec.cast_workspace(target, false)),
                    )?;
                }
            }
        }
    }
    let flat = if active.is_some() {
        vec.clone().with_active_rows(active)?.try_to_flat_shared()?
    } else {
        vec.try_to_flat_shared()?
    };

    macro_rules! widen {
        ($values:expr, $nulls:expr, $variant:ident, $ty:ty) => {{
            let mut values = MutableBuffer::with_capacity(len);
            for &value in $values.as_slice() {
                values.push(value as $ty);
            }
            return Ok(Vector::Flat(FlatVector::$variant {
                values: values.freeze(),
                nulls: $nulls.clone(),
            }));
        }};
    }
    match (&flat, target) {
        (FlatVector::Int32 { values, nulls }, DataType::Int64) => widen!(values, nulls, Int64, i64),
        (FlatVector::Int32 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (FlatVector::Int64 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (FlatVector::Float32 { values, nulls }, DataType::Float64) => {
            widen!(values, nulls, Float64, f64)
        }
        (
            FlatVector::Decimal128 {
                values,
                scale,
                nulls,
                ..
            },
            DataType::Float64,
        ) => {
            let slice = values.as_slice();
            let mag = decimal_magnitude_bound(slice);
            let out = if *scale == 0 {
                if mag <= i64::MAX as u128 {
                    let _phase = goose_ir::timeline::phase("decimal cast i64->f64");
                    goose_vector::AlignedBuffer::from_fn(len, |i| (slice[i] as i64) as f64)
                } else {
                    goose_vector::AlignedBuffer::from_fn(len, |i| slice[i] as f64)
                }
            } else if (1..=22).contains(scale) && mag <= (1u128 << 53) {
                let _phase = goose_ir::timeline::phase("decimal cast i64->f64");
                let decimal_divisor = 10f64.powi(i32::from(*scale));
                goose_vector::AlignedBuffer::from_fn(len, |i| {
                    (slice[i] as i64) as f64 / decimal_divisor
                })
            } else {
                let scale = *scale;
                goose_vector::AlignedBuffer::from_fn(len, |i| {
                    goose_ir::decimal::to_f64(slice[i], scale)
                })
            };
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: out,
                nulls: nulls.clone(),
            }));
        }
        _ => {}
    }

    macro_rules! cast_variant {
        ($value:expr, $variant:ident $(, $extra:pat)*) => {
            match goose_ir::cast_variant_ref($value, target).map_err(VectorError::from)? {
                ScalarValue::Null(_) => Ok(None),
                ScalarValue::$variant(value $(, $extra)*) => Ok(Some(value)),
                _ => unreachable!("variant cast returns its target type"),
            }
        };
    }
    macro_rules! cast_int {
        ($variant:ident) => {{
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                CastValue::Variant(value) => cast_variant!(value, $variant),
                CastValue::Utf8(value) => Ok(Some(parse_int(value, target)?)),
                value => {
                    let value = to_integer(value, &source, target)?;
                    let value = value.try_into().map_err(|_| {
                        VectorError::overflow(format!("Integer {value} overflows {target}"))
                    })?;
                    Ok(Some(value))
                }
            })?;
            FlatVector::$variant { values, nulls }
        }};
    }
    macro_rules! cast_float {
        ($variant:ident, $ty:ty, $dec_fn:path) => {{
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| {
                let result = match value {
                    CastValue::Variant(value) => return cast_variant!(value, $variant),
                    CastValue::Integer(value) => value as $ty,
                    CastValue::Boolean(value) => u8::from(value) as $ty,
                    CastValue::Float32(value) => value as $ty,
                    CastValue::Float64(value) => value as $ty,
                    CastValue::Decimal(value, scale) => $dec_fn(value, scale),
                    CastValue::Utf8(value) => value.trim().parse().map_err(|e| {
                        VectorError::type_mismatch(format!(
                            "Cannot cast Utf8 '{value}' to {target}: {e}"
                        ))
                    })?,
                    _ => return Err(unsupported(&source, target).into()),
                };
                Ok(Some(result))
            })?;
            FlatVector::$variant { values, nulls }
        }};
    }
    let result = match target {
        DataType::Null => unreachable!(),
        DataType::Int8 => cast_int!(Int8),
        DataType::Int16 => cast_int!(Int16),
        DataType::Int32 => {
            if let FlatVector::Date32 { values, nulls } = flat {
                FlatVector::Int32 { values, nulls }
            } else {
                cast_int!(Int32)
            }
        }
        DataType::Int64 => {
            if let FlatVector::TimestampMicros { values, nulls } = flat {
                FlatVector::Int64 { values, nulls }
            } else {
                cast_int!(Int64)
            }
        }
        DataType::UInt8 => cast_int!(UInt8),
        DataType::UInt16 => cast_int!(UInt16),
        DataType::UInt32 => cast_int!(UInt32),
        DataType::UInt64 => cast_int!(UInt64),
        DataType::Float32 => cast_float!(Float32, f32, goose_ir::decimal::to_f32),
        DataType::Float64 => cast_float!(Float64, f64, goose_ir::decimal::to_f64),
        DataType::Boolean => {
            let mut values = MutableBitmap::with_capacity(len);
            let mut validity = MutableBitmap::with_capacity(len);
            let mut has_null = false;
            cast_lanes(&flat, |value| {
                let value = on_cast_lane(value, try_mode, |value| {
                    let b = match value {
                        CastValue::Variant(value) => return cast_variant!(value, Boolean),
                        CastValue::Integer(value) | CastValue::Decimal(value, _) => value != 0,
                        CastValue::Float32(value) => {
                            float_to_bool(f64::from(value)).map_err(VectorError::from)?
                        }
                        CastValue::Float64(value) => {
                            float_to_bool(value).map_err(VectorError::from)?
                        }
                        CastValue::Utf8(value) => {
                            parse_cast_bool(value, "Utf8").map_err(VectorError::from)?
                        }
                        _ => return Err(unsupported(&source, target).into()),
                    };
                    Ok(Some(b))
                })?;
                has_null |= value.is_none();
                validity.push(value.is_some());
                values.push(value.unwrap_or_default());
                Ok(())
            })?;
            FlatVector::Boolean {
                values: values.freeze(),
                nulls: has_null.then(|| validity.freeze()),
            }
        }
        DataType::Decimal(precision, scale) => {
            let (p, s) = (*precision, *scale);
            if let Some(widened) = widen_decimal(&flat, &source, p, s) {
                return Ok(Vector::Flat(widened));
            }
            let (values, nulls) = cast_primitives(&flat, try_mode, |value| {
                let rescale = |v, t| {
                    decimal::rescale(v, t, s).and_then(|c| decimal::checked_coefficient(c, p, s))
                };
                let coefficient = match value {
                    CastValue::Variant(value) => return cast_variant!(value, Decimal128, _, _),
                    CastValue::Integer(value) => rescale(value, 0),
                    CastValue::Boolean(value) => rescale(i128::from(value), 0),
                    CastValue::Decimal(value, scale) => rescale(value, scale),
                    CastValue::Utf8(value) => decimal::parse_coefficient(value, p, s),
                    CastValue::Float32(value) => decimal::from_f64(f64::from(value), p, s),
                    CastValue::Float64(value) => decimal::from_f64(value, p, s),
                    _ => return Err(unsupported(&source, target).into()),
                };
                Ok(Some(coefficient.map_err(VectorError::from)?))
            })?;
            FlatVector::Decimal128 {
                values,
                precision: p,
                scale: s,
                nulls,
            }
        }
        DataType::Date32 => {
            if let FlatVector::Int32 { values, nulls } = flat {
                FlatVector::Date32 { values, nulls }
            } else {
                let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                    CastValue::Variant(value) => cast_variant!(value, Date32),
                    CastValue::Integer(value) if source == DataType::Int64 => {
                        Ok(Some(i32::try_from(value).map_err(|_| {
                            VectorError::overflow("Integer exceeds Date32 range")
                        })?))
                    }
                    CastValue::TimestampMicros(value) => Ok(Some(
                        i32::try_from(value.div_euclid(MICROS_PER_DAY)).map_err(|_| {
                            VectorError::overflow(format!("Timestamp {value} overflows Date32"))
                        })?,
                    )),
                    CastValue::Utf8(value) => Ok(Some(
                        goose_ir::parse_date32(value).map_err(VectorError::from)?,
                    )),
                    _ => Err(unsupported(&source, target).into()),
                })?;
                FlatVector::Date32 { values, nulls }
            }
        }
        DataType::TimestampMicros => {
            if let FlatVector::Int64 { values, nulls } = flat {
                FlatVector::TimestampMicros { values, nulls }
            } else {
                let (values, nulls) = cast_primitives(&flat, try_mode, |value| match value {
                    CastValue::Variant(value) => cast_variant!(value, TimestampMicros),
                    CastValue::Date32(value) => Ok(Some(
                        i64::from(value)
                            .checked_mul(MICROS_PER_DAY)
                            .ok_or_else(|| VectorError::overflow("Date exceeds timestamp range"))?,
                    )),
                    CastValue::Utf8(value) => Ok(Some(
                        parse_iso_timestamp_micros(value).map_err(VectorError::from)?,
                    )),
                    _ => Err(unsupported(&source, target).into()),
                })?;
                FlatVector::TimestampMicros { values, nulls }
            }
        }
        DataType::Utf8 => {
            let mut output = StringViewBuilder::try_with_capacity(len)?;
            let mut format_guard = EvalScratchGuard::default();
            let mut scratch = String::new();
            cast_lanes(&flat, |value| {
                let written = on_cast_lane(value, try_mode, |value| {
                    match value {
                        CastValue::Binary(value) => output.try_append_str(
                            ScalarValue::text_from_binary(value).map_err(VectorError::from)?,
                        )?,
                        CastValue::Variant(value) => {
                            if goose_vector::eval_memory::is_active() {
                                let bytes = variant_scratch_bytes(value);
                                format_guard.try_reserve_total(bytes)?;
                                scratch.clear();
                                scratch.reserve_exact(bytes);
                            }
                            if let Some(value) = value.display_text(&mut scratch) {
                                output.try_append_str(value)?;
                            } else {
                                return Ok(None);
                            }
                        }
                        value => {
                            format_value(value, &mut scratch);
                            output.try_append_str(&scratch)?;
                        }
                    }
                    Ok(Some(()))
                })?;
                if written.is_none() {
                    output.append_null();
                }
                Ok(())
            })?;
            output.finish()
        }
        DataType::Binary => {
            let mut output = BinaryViewBuilder::try_with_capacity(len)?;
            cast_lanes(&flat, |value| {
                let written = on_cast_lane(value, try_mode, |value| {
                    match value {
                        CastValue::Utf8(value) | CastValue::Variant(VariantRef::String(value)) => {
                            let bytes =
                                ScalarValue::binary_from_text(value).map_err(VectorError::from)?;
                            output.try_append(&bytes)?
                        }
                        CastValue::Variant(VariantRef::Binary(value)) => {
                            output.try_append(value)?
                        }
                        CastValue::Variant(VariantRef::JsonNull) => return Ok(None),
                        CastValue::Variant(value) => {
                            return Err(VectorError::type_mismatch(format!(
                                "Cannot cast Variant {} to Binary",
                                value.type_name()
                            ))
                            .into());
                        }
                        _ => return Err(unsupported(&source, target).into()),
                    }
                    Ok(Some(()))
                })?;
                if written.is_none() {
                    output.append_null();
                }
                Ok(())
            })?;
            output.finish()
        }
        DataType::Variant => return cast_flat_to_variant(&flat),
        _ => exn::bail!(VectorError::type_mismatch(format!(
            "Unsupported cast target type: {target:?}"
        ))),
    };
    Ok(Vector::Flat(result))
}

pub fn cast_vector(vec: &Vector, target: &DataType) -> exn::Result<Vector, VectorError> {
    cast_vector_with_active(vec, None, target, false)
}

/// Fault-tolerant TRY_CAST with SQL NULL for individual conversion errors.
#[cfg(feature = "test-utils")]
pub fn try_cast_vector(vec: &Vector, target: &DataType) -> exn::Result<Vector, VectorError> {
    cast_vector_with_active(vec, None, target, true)
}

/// Evaluates `CAST(arg AS target)` respecting active lanes.
pub fn eval_cast(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    target: &DataType,
) -> exn::Result<Vector, FunctionError> {
    cast_vector_with_active(
        arg,
        active.and_then(SelectivityVector::bitmap),
        target,
        false,
    )
    .map_err(FunctionError::from_vector)
}

/// Evaluates `TRY_CAST(arg AS target)` respecting active lanes.
pub fn eval_try_cast(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    target: &DataType,
) -> exn::Result<Vector, FunctionError> {
    cast_vector_with_active(
        arg,
        active.and_then(SelectivityVector::bitmap),
        target,
        true,
    )
    .map_err(FunctionError::from_vector)
}

fn cast_flat_to_variant(flat: &FlatVector) -> exn::Result<Vector, VectorError> {
    let len = flat.len();
    let mut out = VariantVectorBuilder::try_with_capacity(len)?;
    let mut vb = goose_ir::VariantBuilder::new();
    macro_rules! encode_slice {
        ($slice:expr, $nulls:expr, |$item:ident| $add:stmt) => {
            encode_slice!($slice, $nulls, |$item| 0, $add);
        };
        ($slice:expr, $nulls:expr, |$item:ident| $payload:expr, $add:stmt) => {
            for (i, $item) in $slice.iter().enumerate() {
                if $nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    out.append_null();
                } else {
                    out.try_reserve_row($payload, 1)?;
                    $add
                    out.try_append_builder(&mut vb)?;
                }
            }
        };
    }
    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            for i in 0..len {
                if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    out.append_null();
                } else {
                    out.try_reserve_row(0, 1)?;
                    vb.add_bool(values.is_set(i));
                    out.try_append_builder(&mut vb)?;
                }
            }
        }
        FlatVector::Int8 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::Int16 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::UInt8 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt16 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(u64::from(*v)));
        }
        FlatVector::UInt64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_u64(*v));
        }
        FlatVector::Int32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(i64::from(*v)));
        }
        FlatVector::Int64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_i64(*v));
        }
        FlatVector::Float32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_f32(*v));
        }
        FlatVector::Float64 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_f64(*v));
        }
        FlatVector::Decimal128 {
            values,
            scale,
            nulls,
            ..
        } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_decimal128(*v, *scale));
        }
        FlatVector::Date32 { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_date32(*v));
        }
        FlatVector::TimestampMicros { values, nulls } => {
            encode_slice!(values.as_slice(), nulls, |v| vb.add_timestamp_micros(*v));
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            ..
        } => {
            encode_slice!(
                views.as_slice(),
                nulls,
                |v| v.len as usize,
                vb.add_string(v.try_as_str(buffers)?)
                    .map_err(VectorError::from)?
            );
        }
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        } => {
            encode_slice!(
                views.as_slice(),
                nulls,
                |v| v.0.len as usize,
                vb.add_binary(v.0.as_bytes(buffers))
                    .map_err(VectorError::from)?
            );
        }
        FlatVector::Variant { .. } => return Ok(Vector::Flat(flat.clone())),
    }
    Ok(Vector::Flat(out.try_finish()?))
}
