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

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::parse_date32;

use crate::binder::SqlBinder;
use crate::binder::expr::SelectAliases;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::DateTimeField;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::UnaryOperator;
use crate::syntax::ast::Value;

impl SqlBinder<'_> {
    pub(crate) fn lower_unary_op(
        &self,
        op: &UnaryOperator,
        inner: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let bound = self.lower_expr(inner, scope, aliases)?;
        match op {
            UnaryOperator::Not => Ok(UntypedExpr::UnaryExpr {
                op: UnaryOp::Not,
                expr: Box::new(bound),
            }),
            UnaryOperator::BitwiseNot => Ok(UntypedExpr::UnaryExpr {
                op: UnaryOp::BitNot,
                expr: Box::new(bound),
            }),
            UnaryOperator::Plus => Ok(bound),
            UnaryOperator::Minus => fold_unary_minus(inner, bound),
        }
    }

    pub(crate) fn lower_extract(
        &self,
        field: &DateTimeField,
        expr: &SqlExpr,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        let value = self.lower_expr(expr, scope, aliases)?;
        let special = match field {
            DateTimeField::Year => Some(ScalarFunc::ExtractYear),
            DateTimeField::Month => Some(ScalarFunc::ExtractMonth),
            DateTimeField::Day => Some(ScalarFunc::ExtractDay),
            DateTimeField::Epoch => Some(ScalarFunc::ExtractEpoch),
            _ => None,
        };
        if let Some(func) = special {
            return Ok(UntypedExpr::ScalarFunction {
                func,
                args: vec![value],
            });
        }
        let part = match field {
            DateTimeField::Quarter => "quarter",
            DateTimeField::Week | DateTimeField::IsoWeek => "week",
            DateTimeField::Doy => "doy",
            DateTimeField::Dow => "dow",
            DateTimeField::Isodow => "isodow",
            DateTimeField::Hour => "hour",
            DateTimeField::Minute => "minute",
            DateTimeField::Second => "second",
            DateTimeField::Millisecond => "millisecond",
            DateTimeField::Microsecond => "microsecond",
            DateTimeField::Year
            | DateTimeField::Month
            | DateTimeField::Day
            | DateTimeField::Epoch => unreachable!("handled above"),
        };
        Ok(UntypedExpr::ScalarFunction {
            func: ScalarFunc::DatePart,
            args: vec![UntypedExpr::Literal(ScalarValue::Utf8(part.into())), value],
        })
    }
}

pub(crate) fn fold_unary_minus(
    raw_expr: &SqlExpr,
    bound: UntypedExpr,
) -> exn::Result<UntypedExpr, SqlError> {
    if let ExprKind::Value(v) = &raw_expr.kind
        && let Value::Number(s) = &v.value
        && s == "9223372036854775808"
    {
        return Ok(UntypedExpr::Literal(ScalarValue::Int64(i64::MIN)));
    }
    // Fold unary minus directly onto positive numeric literals.
    match bound {
        UntypedExpr::Literal(ScalarValue::Int32(v)) => Ok(UntypedExpr::Literal(
            v.checked_neg()
                .map_or_else(|| ScalarValue::Int64(-(v as i64)), ScalarValue::Int32),
        )),
        UntypedExpr::Literal(ScalarValue::Int64(v)) => v
            .checked_neg()
            .map(|neg| UntypedExpr::Literal(ScalarValue::Int64(neg)))
            .ok_or_else(|| {
                exn::Exn::new(SqlError::overflow("Integer literal overflow on negation"))
            }),
        UntypedExpr::Literal(ScalarValue::Decimal128(v, p, s)) => v
            .checked_neg()
            .map(|neg| UntypedExpr::Literal(ScalarValue::Decimal128(neg, p, s)))
            .ok_or_else(|| {
                exn::Exn::new(SqlError::overflow("Decimal literal overflow on negation"))
            }),
        UntypedExpr::Literal(ScalarValue::Float32(v)) => {
            Ok(UntypedExpr::Literal(ScalarValue::Float32(-v)))
        }
        UntypedExpr::Literal(ScalarValue::Float64(v)) => {
            Ok(UntypedExpr::Literal(ScalarValue::Float64(-v)))
        }
        other => Ok(UntypedExpr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(other),
        }),
    }
}

pub(crate) fn bind_typed_string(ts: &ast::TypedString) -> exn::Result<UntypedExpr, SqlError> {
    let invalid_literal = |mut error: SqlError| {
        error.diagnostic = Some(goose_ir::TypeDiagnostic::InvalidLiteral);
        error.with_span(ts.value.span)
    };
    let raw = ts.value.clone().into_string().ok_or_else(|| {
        invalid_literal(SqlError::invalid_sql(
            "Expected a string in a typed literal",
        ))
    })?;
    let value = match ts.data_type.name.as_str() {
        "DATE" => parse_date32(&raw)
            .map(ScalarValue::Date32)
            .map_err(SqlError::from),
        "TIMESTAMP" | "TIMESTAMPTZ" => {
            bind_timestamp_type(&ts.data_type)?;
            goose_function::temporal::parse_timestamp_literal(&raw)
                .map(ScalarValue::TimestampMicros)
                .ok_or_else(|| SqlError::invalid_sql("Invalid UTC timestamp literal"))
        }
        other => Err(
            SqlError::invalid_sql(format!("Unsupported typed string literal: {other}"))
                .with_span(ts.data_type.span),
        ),
    };
    Ok(UntypedExpr::Literal(value.map_err(invalid_literal)?))
}

pub(crate) fn bind_value_untyped(
    binder: &SqlBinder<'_>,
    val: &Value,
) -> exn::Result<UntypedExpr, SqlError> {
    match val {
        Value::Number(s) => {
            if !s.contains(['e', 'E']) && (s.contains('.') || s.parse::<i64>().is_err()) {
                let (a, b) = s.split_once('.').unwrap_or((s.as_str(), ""));
                let p = u8::try_from((a.trim_start_matches('0').len() + b.len()).max(1))
                    .map_err(|_| SqlError::invalid_sql("Decimal literal too wide"))?;
                let scale = i8::try_from(b.len())
                    .map_err(|_| SqlError::invalid_sql("Decimal scale exceeds 38"))?;
                Ok(UntypedExpr::Literal(
                    goose_ir::decimal::parse(s, p, scale).map_err(SqlError::from)?,
                ))
            } else if s.contains(['e', 'E']) {
                let v = s.parse::<f64>().map_err(|e| {
                    SqlError::invalid_sql(format!("Invalid float literal '{s}': {e}"))
                })?;
                // Parsing saturates an out-of-range exponent to infinity.
                if !v.is_finite() {
                    exn::bail!(SqlError::overflow(format!(
                        "Float literal '{s}' is out of range for DOUBLE"
                    )));
                }
                Ok(UntypedExpr::Literal(ScalarValue::Float64(v)))
            } else {
                let v = s.parse::<i64>().map_err(|e| {
                    SqlError::invalid_sql(format!("Invalid integer literal '{s}': {e}"))
                })?;
                Ok(UntypedExpr::Literal(ScalarValue::Int64(v)))
            }
        }
        Value::String(s) => Ok(UntypedExpr::Literal(ScalarValue::Utf8(s.clone()))),
        Value::HexStringLiteral(s) => Ok(UntypedExpr::Literal(ScalarValue::Binary(
            goose_ir::types::decode_hex(s).map_err(|e| SqlError::invalid_sql(e.to_string()))?,
        ))),
        Value::Boolean(b) => Ok(UntypedExpr::Literal(ScalarValue::Boolean(*b))),
        Value::Null => Ok(UntypedExpr::Literal(ScalarValue::Null(DataType::Null))),
        Value::Placeholder(token) => Ok(UntypedExpr::Literal(binder.parameter(token)?.clone())),
    }
}

fn bind_timestamp_type(dt: &ast::DataType) -> exn::Result<DataType, SqlError> {
    match dt.precision {
        None | Some(6) => Ok(DataType::TimestampMicros),
        Some(p) => Err(SqlError::invalid_sql(format!(
            "{} supports only microsecond precision (6), got {p}",
            dt.name
        ))
        .with_span(dt.span)
        .into()),
    }
}

pub(crate) fn bind_data_type(dt: &ast::DataType) -> exn::Result<DataType, SqlError> {
    let name = dt.name.as_str();
    let signed = match name {
        "TINYINT" | "INT1" => Some((DataType::Int8, DataType::UInt8)),
        "SMALLINT" | "INT2" | "INT16" => Some((DataType::Int16, DataType::UInt16)),
        "INT" | "INTEGER" | "INT4" | "INT32" => Some((DataType::Int32, DataType::UInt32)),
        "BIGINT" | "INT8" | "INT64" => Some((DataType::Int64, DataType::UInt64)),
        _ => None,
    };
    if let Some((signed, unsigned)) = signed {
        return Ok(if dt.unsigned { unsigned } else { signed });
    }
    if dt.unsigned {
        return Err(SqlError::invalid_sql(format!("Unsupported SQL type {dt}")).into());
    }
    Ok(match name {
        "BOOL" | "BOOLEAN" => DataType::Boolean,
        "UTINYINT" | "UINT8" => DataType::UInt8,
        "USMALLINT" | "UINT16" => DataType::UInt16,
        "UINT" | "UINTEGER" | "UINT32" => DataType::UInt32,
        "UBIGINT" | "UINT64" => DataType::UInt64,
        "BINARY" | "VARBINARY" | "BYTEA" | "BLOB" => DataType::Binary,
        "FLOAT" => match dt.precision {
            Some(1..=24) => DataType::Float32,
            None | Some(25..=53) => DataType::Float64,
            Some(p) => {
                return Err(SqlError::invalid_sql(format!(
                    "FLOAT precision must be between 1 and 53 bits, got {p}"
                ))
                .with_span(dt.span)
                .into());
            }
        },
        "REAL" | "FLOAT4" | "FLOAT32" => DataType::Float32,
        "DOUBLE" | "DOUBLE PRECISION" | "FLOAT64" | "FLOAT8" => DataType::Float64,
        "DEC" | "DECIMAL" | "NUMERIC" => {
            let p = match dt.precision {
                Some(precision) => precision.try_into().map_err(|_| {
                    SqlError::invalid_sql("Invalid decimal precision").with_span(dt.span)
                })?,
                None => 38,
            };
            let s =
                dt.scale.unwrap_or(0).try_into().map_err(|_| {
                    SqlError::invalid_sql("Invalid decimal scale").with_span(dt.span)
                })?;
            goose_ir::decimal::decimal_type(p, s)
                .map_err(|err| SqlError::from(err).with_span(dt.span))?
        }
        "VARCHAR" | "CHAR" | "CHARACTER" | "CHARACTER VARYING" | "TEXT" | "STRING" => {
            DataType::Utf8
        }
        "DATE" => DataType::Date32,
        "TIMESTAMP" | "TIMESTAMPTZ" => bind_timestamp_type(dt)?,
        "VARIANT" | "JSON" | "JSONB" => DataType::Variant,
        _ => return Err(SqlError::invalid_sql(format!("Unsupported SQL type: {dt}")).into()),
    })
}
