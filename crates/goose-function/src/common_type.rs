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

//! Binding-time type resolution over the original inputs of a variadic expression.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::SourceSpan;
use goose_ir::TypeDiagnostic;

use crate::FunctionError;

/// Original operand, with optional source location and context-sensitive literal value.
pub struct TypeInput<'a> {
    data_type: DataType,
    span: Option<SourceSpan>,
    literal: Option<&'a ScalarValue>,
}

impl<'a> TypeInput<'a> {
    pub fn typed(data_type: DataType, span: Option<SourceSpan>) -> Self {
        Self {
            data_type,
            span,
            literal: None,
        }
    }

    pub fn expression(expr: &'a Expr, span: Option<SourceSpan>, allow_literal: bool) -> Self {
        if let Expr::Literal(value) = expr
            && allow_literal
        {
            return Self::literal(value, span);
        }
        Self::typed(expr.get_type(), span)
    }

    pub fn literal(value: &'a ScalarValue, span: Option<SourceSpan>) -> Self {
        let contextual = matches!(
            value,
            ScalarValue::Int64(_)
                | ScalarValue::Decimal128(..)
                | ScalarValue::Utf8(_)
                | ScalarValue::Float64(_)
                | ScalarValue::Null(DataType::Null)
        );
        Self {
            data_type: value.data_type(),
            span,
            literal: contextual.then_some(value),
        }
    }
}

/// Bind untyped literals against the type supplied by the surrounding expressions.
/// Whole and fractional widths come from each original input, before any integer promotion.
pub fn common_type(
    inputs: &[TypeInput<'_>],
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    if inputs.iter().all(|i| i.literal.is_none()) {
        return resolve(inputs.iter().map(|i| (&i.data_type, i.span)), context);
    }
    let fixed = inputs
        .iter()
        .filter(|i| i.literal.is_none())
        .map(|i| (&i.data_type, i.span));
    let target = resolve(fixed, context)
        .ok()
        .filter(|ty| *ty != DataType::Null)
        .or_else(|| {
            inputs
                .iter()
                .map(|i| &i.data_type)
                .filter(|ty| ty.is_float())
                .max_by_key(|ty| ty.nominal_byte_width())
                .cloned()
        });
    let effective = inputs
        .iter()
        .map(|input| {
            let mut ty = &input.data_type;
            // Untyped NULL takes the finished type and contributes no precision of its own.
            if *ty == DataType::Null {
                return Ok((ty, input.span));
            }
            if let (Some(to), Some(value)) = (&target, input.literal) {
                if &value.data_type() == to || coerce_literal(value, to).is_some() {
                    ty = to;
                } else if matches!(value, ScalarValue::Utf8(_))
                    && matches!(to, DataType::Date32 | DataType::TimestampMicros)
                {
                    let mut error =
                        FunctionError::invalid_sql(format!("Invalid {to} literal in {context}"));
                    error.diagnostic = Some(TypeDiagnostic::InvalidLiteral);
                    error.span = input.span;
                    return Err(exn::Exn::new(error));
                }
            }
            Ok((ty, input.span))
        })
        .collect::<Result<Vec<_>, _>>()?;
    resolve(effective.into_iter(), context)
}

/// Convert a literal only when its value is represented exactly in the target type.
pub fn coerce_literal(value: &ScalarValue, target: &DataType) -> Option<ScalarValue> {
    let source = value.data_type();
    if value.is_null()
        || source == *target
        || (source == DataType::Utf8
            && matches!(target, DataType::Date32 | DataType::TimestampMicros))
        || (source.is_integer() && target.is_integer())
        || (source == DataType::Float32 && *target == DataType::Float64)
    {
        return value.cast_to(target).ok();
    }
    if let (ScalarValue::Float64(v), DataType::Float32) = (value, target) {
        let narrowed = *v as f32;
        return (f64::from(narrowed) == *v).then_some(ScalarValue::Float32(narrowed));
    }
    let (coefficient, scale) = goose_ir::decimal::coefficient(value)?;
    if matches!(target, DataType::Decimal(..)) || target.is_integer() {
        let converted = value.cast_to(target).ok()?;
        return value
            .sql_partial_cmp(&converted)?
            .is_eq()
            .then_some(converted);
    }
    let precision = match target {
        DataType::Float32 => f32::MANTISSA_DIGITS,
        DataType::Float64 => f64::MANTISSA_DIGITS,
        _ => return None,
    };
    let number = exact_float(coefficient, scale, precision)?;
    Some(if *target == DataType::Float32 {
        ScalarValue::Float32(number as f32)
    } else {
        ScalarValue::Float64(number)
    })
}

/// BETWEEN must preserve both bounds if their common type could round any operand.
pub(crate) fn needs_exact_bounds(common: &DataType, operands: [&DataType; 3]) -> bool {
    common.is_float()
        && operands.iter().any(|ty| {
            matches!(
                ty,
                DataType::Int64 | DataType::UInt64 | DataType::Decimal(..)
            )
        })
}

pub(crate) fn exact_float(coefficient: i128, scale: i8, precision: u32) -> Option<f64> {
    // c / 10^s has an exact binary representation only if 5^s divides c.
    // Remove those factors before converting, so a large coefficient cannot double-round.
    let divisor = 5_i128.checked_pow(u32::try_from(scale).ok()?)?;
    if coefficient % divisor != 0 {
        return None;
    }
    let binary = coefficient / divisor;
    let bits = binary.unsigned_abs();
    if bits != 0 && u128::BITS - bits.leading_zeros() - bits.trailing_zeros() > precision {
        return None;
    }
    Some(binary as f64 * 2f64.powi(-i32::from(scale)))
}

fn resolve<'a>(
    inputs: impl Iterator<Item = (&'a DataType, Option<SourceSpan>)>,
    context: &str,
) -> exn::Result<DataType, FunctionError> {
    let mut result = DataType::Null;
    let mut previous = None;
    let mut widest_whole = None;
    let mut widest_scale = None;
    let mut whole_digits = 0_i32;
    let mut scale = 0_i32;
    for (ty, span) in inputs.filter(|(ty, _)| **ty != DataType::Null) {
        let mut witness = previous;
        if let Some((p, s)) = goose_ir::decimal::parts(ty) {
            let integer_digits = i32::from(p) - i32::from(s);
            if integer_digits > whole_digits {
                whole_digits = integer_digits;
                witness = widest_scale;
                widest_whole = Some((ty, span));
            }
            if i32::from(s) > scale {
                scale = i32::from(s);
                witness = widest_whole;
                widest_scale = Some((ty, span));
            }
        }
        let error = |message, diagnostic, prior: Option<(&DataType, Option<SourceSpan>)>| {
            let mut error = FunctionError::type_mismatch(message);
            error.diagnostic = Some(diagnostic);
            error.span = span;
            if let Some((prior_type, prior_span)) = prior {
                error.related_span = prior_span;
                error.conflicting_types = Some(Box::new([ty.clone(), DataType::clone(prior_type)]));
            }
            error
        };
        result = match (&result, ty) {
            (DataType::Null, ty) => ty.clone(),
            (a, b) if a.is_integer() && b.is_integer() => {
                DataType::super_type(a, b).expect("integer types always have a common type")
            }
            (a, b)
                if goose_ir::decimal::parts(a).is_some()
                    && goose_ir::decimal::parts(b).is_some() =>
            {
                goose_ir::decimal::decimal_type(whole_digits + scale, scale).map_err(|_| {
                    error(
                        format!(
                            "{context} requires {} decimal digits, maximum is 38",
                            whole_digits + scale
                        ),
                        TypeDiagnostic::CommonPrecisionOverflow,
                        witness,
                    )
                })?
            }
            (DataType::Date32, DataType::TimestampMicros)
            | (DataType::TimestampMicros, DataType::Date32) => DataType::TimestampMicros,
            (a, b) if a.widens_to(b) => b.clone(),
            (a, b) if b.widens_to(a) => a.clone(),
            (a, b) => {
                return Err(error(
                    format!("Incompatible types in {context}: {a} and {b}. Use an explicit CAST."),
                    TypeDiagnostic::NoCommonType,
                    previous,
                )
                .into());
            }
        };
        previous = Some((ty, span));
    }
    Ok(result)
}
