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

//! Dense and active-lane unary arithmetic/bitwise kernels (`-x`, `ABS`, `~x`).

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::SelectivityVector;
use goose_vector::bitmap::Bitmap;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::DictionaryVector;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::error::FunctionError;
use crate::kernels::arith::FloatCanonical;
use crate::kernels::arith::mask_vector;

#[inline]
fn eval_checked_int_slice<T: Copy + Default + Send + Sync + 'static>(
    values: &[T],
    nulls: Option<&Bitmap>,
    overflow_msg: &str,
    mut f: impl FnMut(T) -> Option<T>,
) -> exn::Result<goose_vector::buffer::AlignedBuffer<T>, VectorError> {
    let mut out = MutableBuffer::with_capacity(values.len());
    for (i, &v) in values.iter().enumerate() {
        if nulls.is_none_or(|n| n.is_set(i)) {
            let res = f(v).ok_or_else(|| VectorError::overflow(overflow_msg))?;
            out.push(res);
        } else {
            out.push(T::default());
        }
    }
    Ok(out.freeze())
}

fn eval_dict_unary(
    vec: &Vector,
    eval: fn(&Vector) -> exn::Result<Vector, VectorError>,
) -> Option<Vector> {
    let Vector::Dictionary(d) = vec else {
        return None;
    };
    if d.values.len() >= d.indices.len() {
        return None;
    }
    let Ok(Vector::Flat(flat)) = eval(&d.values.to_vector()) else {
        return None;
    };
    if flat.len() != d.values.len() {
        return None;
    }
    Some(Vector::Dictionary(DictionaryVector {
        indices: d.indices.clone(),
        values: Arc::new(flat),
        nulls: d.nulls.clone(),
    }))
}

macro_rules! eval_signed_unary {
    (
        $vec:expr,
        op_name: $op_name:literal,
        int_overflow: $int_overflow:literal,
        dec_overflow: $dec_overflow:literal,
        int_fn: $int_fn:ident,
        f32_fn: $f32_fn:expr,
        f64_fn: $f64_fn:expr
    ) => {{
        let vec = $vec;
        let f32_fn = $f32_fn;
        let f64_fn = $f64_fn;
        if let Vector::Constant(c) = vec {
            if c.value().is_null() || c.len == 0 {
                return Ok(vec.clone());
            }
            let v = match c.value() {
                ScalarValue::Int8(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int8)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int16(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int16)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int32(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int32)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Int64(x) => x
                    .$int_fn()
                    .map(ScalarValue::Int64)
                    .ok_or_else(|| VectorError::overflow($int_overflow))?,
                ScalarValue::Decimal128(x, p, s) => x
                    .$int_fn()
                    .map(|v| ScalarValue::Decimal128(v, *p, *s))
                    .ok_or_else(|| VectorError::overflow($dec_overflow))?,
                ScalarValue::Float32(x) => ScalarValue::Float32(f32_fn(*x)),
                ScalarValue::Float64(x) => ScalarValue::Float64(f64_fn(*x)),
                other => exn::bail!(VectorError::type_mismatch(format!(
                    "{} not supported on {other}",
                    $op_name
                ))),
            };
            return Ok(Vector::new_constant(v, c.len));
        }
        if matches!(vec.data_type(), DataType::Decimal(..)) {
            let FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } = vec.to_flat()
            else {
                unreachable!()
            };
            let frozen = eval_checked_int_slice(
                values.as_slice(),
                nulls.as_ref(),
                $dec_overflow,
                i128::$int_fn,
            )?;
            return Ok(Vector::Flat(FlatVector::Decimal128 {
                values: frozen,
                precision,
                scale,
                nulls,
            }));
        }
        let out = match vec.to_flat() {
            FlatVector::Int8 { values, nulls } => FlatVector::Int8 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i8::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int16 { values, nulls } => FlatVector::Int16 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i16::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int32 { values, nulls } => FlatVector::Int32 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i32::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Int64 { values, nulls } => FlatVector::Int64 {
                values: eval_checked_int_slice(
                    values.as_slice(),
                    nulls.as_ref(),
                    $int_overflow,
                    i64::$int_fn,
                )?,
                nulls,
            },
            FlatVector::Float32 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f32_fn(v));
                }
                FlatVector::Float32 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            FlatVector::Float64 { values, nulls } => {
                let mut mb = MutableBuffer::with_capacity(values.len());
                for &v in values.as_slice() {
                    mb.push(f64_fn(v));
                }
                FlatVector::Float64 {
                    values: mb.freeze(),
                    nulls,
                }
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "{} not supported on {:?}",
                $op_name,
                other.data_type()
            ))),
        };
        Ok(Vector::Flat(out))
    }};
}

pub fn eval_unary_neg(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Some(dict) = eval_dict_unary(vec, eval_unary_neg) {
        return Ok(dict);
    }
    eval_signed_unary!(
        vec,
        op_name: "Negation",
        int_overflow: "Integer negation overflow",
        dec_overflow: "Decimal negation overflow",
        int_fn: checked_neg,
        f32_fn: |v: f32| (-v).canonicalize_nan(),
        f64_fn: |v: f64| (-v).canonicalize_nan()
    )
}

pub fn eval_abs(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type().is_unsigned_integer() {
        return Ok(vec.clone());
    }
    if let Some(dict) = eval_dict_unary(vec, eval_abs) {
        return Ok(dict);
    }
    eval_signed_unary!(
        vec,
        op_name: "ABS",
        int_overflow: "Integer abs overflow",
        dec_overflow: "Decimal abs overflow",
        int_fn: checked_abs,
        f32_fn: |v: f32| v.abs().canonicalize_nan(),
        f64_fn: |v: f64| v.abs().canonicalize_nan()
    )
}

pub fn eval_bit_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if vec.data_type() == DataType::Null {
        return Ok(vec.clone());
    }
    if let Some(dict) = eval_dict_unary(vec, eval_bit_not) {
        return Ok(dict);
    }
    macroweave::splice!(
        Var in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {{
            if let Vector::Constant(c) = vec {
                return match c.value() {
                    #(ScalarValue::Var(v) => Ok(Vector::new_constant(ScalarValue::Var(!v), c.len)),)*
                    ScalarValue::Null(dt) if dt.is_integer() => Ok(vec.clone()),
                    _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
                };
            }
            match vec.try_to_flat()? {
                #(FlatVector::Var { values, nulls } => {
                    let mut out = MutableBuffer::with_capacity(values.len());
                    for value in values.iter() { out.push(!value); }
                    Ok(Vector::Flat(FlatVector::Var { values: out.freeze(), nulls }))
                },)*
                _ => exn::bail!(VectorError::type_mismatch("Bitwise NOT requires an integer")),
            }
        }}
    )
}

pub(crate) fn eval_bit_not_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if matches!(arg, Vector::Constant(_)) {
        let scalar = eval_bit_not(arg).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    eval_bit_not(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

fn masked_signed_unary(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    eval: fn(&Vector) -> exn::Result<Vector, VectorError>,
) -> exn::Result<Vector, FunctionError> {
    if arg.data_type() == DataType::Null
        || arg.is_empty()
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(arg.data_type(), arg.len()));
    }
    if active.is_none() {
        return eval(arg).map_err(FunctionError::from_vector);
    }
    if matches!(arg, Vector::Constant(_)) {
        let scalar = eval(arg).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    eval(&mask_vector(arg, active)?).map_err(FunctionError::from_vector)
}

/// Evaluates unary negation on selected lanes.
pub(crate) fn eval_unary_neg_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, eval_unary_neg)
}

/// Evaluates absolute value on selected lanes.
pub(crate) fn eval_abs_active(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    masked_signed_unary(arg, active, eval_abs)
}
