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

//! Exact infallible overflow error-predicate synthesis for checked integer arithmetic.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::lit;

use crate::algebra::expr_is_infallible_folded;

fn signed_bounds(dt: &DataType) -> Option<(i128, i128)> {
    match dt {
        DataType::Int8 => Some((i8::MIN as i128, i8::MAX as i128)),
        DataType::Int16 => Some((i16::MIN as i128, i16::MAX as i128)),
        DataType::Int32 => Some((i32::MIN as i128, i32::MAX as i128)),
        DataType::Int64 => Some((i64::MIN as i128, i64::MAX as i128)),
        _ => None,
    }
}

fn unsigned_max(dt: &DataType) -> Option<u128> {
    match dt {
        DataType::UInt8 => Some(u8::MAX as u128),
        DataType::UInt16 => Some(u16::MAX as u128),
        DataType::UInt32 => Some(u32::MAX as u128),
        DataType::UInt64 => Some(u64::MAX as u128),
        _ => None,
    }
}

fn signed_literal_value(expr: &Expr, dt: &DataType) -> Option<i128> {
    let Expr::Literal(val) = expr else {
        return None;
    };
    match (dt, val) {
        (DataType::Int8, ScalarValue::Int8(v)) => Some(*v as i128),
        (DataType::Int16, ScalarValue::Int16(v)) => Some(*v as i128),
        (DataType::Int32, ScalarValue::Int32(v)) => Some(*v as i128),
        (DataType::Int64, ScalarValue::Int64(v)) => Some(*v as i128),
        _ => None,
    }
}

fn unsigned_literal_value(expr: &Expr, dt: &DataType) -> Option<u128> {
    let Expr::Literal(val) = expr else {
        return None;
    };
    match (dt, val) {
        (DataType::UInt8, ScalarValue::UInt8(v)) => Some(*v as u128),
        (DataType::UInt16, ScalarValue::UInt16(v)) => Some(*v as u128),
        (DataType::UInt32, ScalarValue::UInt32(v)) => Some(*v as u128),
        (DataType::UInt64, ScalarValue::UInt64(v)) => Some(*v as u128),
        _ => None,
    }
}

fn signed_literal_expr(dt: &DataType, v: i128) -> Expr {
    match dt {
        DataType::Int8 => lit(v as i8),
        DataType::Int16 => lit(v as i16),
        DataType::Int32 => lit(v as i32),
        DataType::Int64 => lit(v as i64),
        _ => unreachable!("non-signed integer type"),
    }
}

fn unsigned_literal_expr(dt: &DataType, v: u128) -> Expr {
    match dt {
        DataType::UInt8 => lit(v as u8),
        DataType::UInt16 => lit(v as u16),
        DataType::UInt32 => lit(v as u32),
        DataType::UInt64 => lit(v as u64),
        _ => unreachable!("non-unsigned integer type"),
    }
}

fn combine_or(mut parts: Vec<Expr>) -> Expr {
    if parts.is_empty() {
        return lit(false);
    }
    let first = parts.remove(0);
    parts.into_iter().fold(first, Expr::or)
}

/// Returns a pure, infallible Boolean expression over `schema` that evaluates to `TRUE` iff
/// evaluating `expr` on a row will raise a runtime error (and `FALSE` or `NULL` otherwise, so
/// `Filter(pred)` selects exactly the failing rows).
///
/// Returns `None` when `expr`'s failure condition cannot be expressed infallibly.
pub fn checked_expr_error_predicate(expr: &Expr, schema: &Schema) -> Option<Expr> {
    if expr_is_infallible_folded(expr, schema, true) {
        return Some(lit(false));
    }
    match expr {
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: inner,
            data_type,
        } => {
            let (min, _) = signed_bounds(data_type)?;
            if !expr_is_infallible_folded(inner, schema, true)
                || inner.data_type(schema).ok().as_ref() != Some(data_type)
            {
                return None;
            }
            let pred = (**inner).clone().eq(signed_literal_expr(data_type, min));
            debug_assert!(expr_is_infallible_folded(&pred, schema, true));
            Some(pred)
        }
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul),
            right,
            data_type,
        } => {
            if let Some((min, max)) = signed_bounds(data_type) {
                let pred = if let Some(c) = signed_literal_value(right, data_type) {
                    if !expr_is_infallible_folded(left, schema, true)
                        || left.data_type(schema).ok().as_ref() != Some(data_type)
                    {
                        return None;
                    }
                    signed_op_const_overflow((**left).clone(), *op, c, false, data_type, min, max)
                } else {
                    let c = signed_literal_value(left, data_type)?;
                    if !expr_is_infallible_folded(right, schema, true)
                        || right.data_type(schema).ok().as_ref() != Some(data_type)
                    {
                        return None;
                    }
                    signed_op_const_overflow((**right).clone(), *op, c, true, data_type, min, max)
                };
                debug_assert!(expr_is_infallible_folded(&pred, schema, true));
                return Some(pred);
            }
            if let Some(max) = unsigned_max(data_type) {
                let pred = if let Some(c) = unsigned_literal_value(right, data_type) {
                    if !expr_is_infallible_folded(left, schema, true)
                        || left.data_type(schema).ok().as_ref() != Some(data_type)
                    {
                        return None;
                    }
                    unsigned_op_const_overflow((**left).clone(), *op, c, false, data_type, max)
                } else {
                    let c = unsigned_literal_value(left, data_type)?;
                    if !expr_is_infallible_folded(right, schema, true)
                        || right.data_type(schema).ok().as_ref() != Some(data_type)
                    {
                        return None;
                    }
                    unsigned_op_const_overflow((**right).clone(), *op, c, true, data_type, max)
                };
                debug_assert!(expr_is_infallible_folded(&pred, schema, true));
                return Some(pred);
            }
            None
        }
        _ => None,
    }
}

fn signed_op_const_overflow(
    x: Expr,
    op: BinaryOp,
    c: i128,
    const_on_left: bool,
    dt: &DataType,
    min: i128,
    max: i128,
) -> Expr {
    let mut parts = Vec::new();
    match op {
        BinaryOp::Add => {
            if c > 0 {
                let limit = max - c;
                if limit < max {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Gt,
                        signed_literal_expr(dt, limit),
                    ));
                }
            } else if c < 0 {
                let limit = min - c;
                if limit > min {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Lt,
                        signed_literal_expr(dt, limit),
                    ));
                }
            }
        }
        BinaryOp::Sub if !const_on_left => {
            // x - c overflows iff x - c < min (c > 0) or x - c > max (c < 0).
            if c > 0 {
                let limit = min + c;
                if limit > min {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Lt,
                        signed_literal_expr(dt, limit),
                    ));
                }
            } else if c < 0 {
                let limit = max + c;
                if limit < max {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Gt,
                        signed_literal_expr(dt, limit),
                    ));
                }
            }
        }
        BinaryOp::Sub => {
            // c - x overflows iff c - x < min (x > c - min) or c - x > max (x < c - max).
            let hi = c - min;
            if hi < max {
                parts.push(goose_ir::binary(
                    x.clone(),
                    BinaryOp::Gt,
                    signed_literal_expr(dt, hi),
                ));
            }
            let lo = c - max;
            if lo > min {
                parts.push(goose_ir::binary(
                    x,
                    BinaryOp::Lt,
                    signed_literal_expr(dt, lo),
                ));
            }
        }
        BinaryOp::Mul => {
            if c == -1 {
                parts.push(x.eq(signed_literal_expr(dt, min)));
            } else if c > 1 {
                let hi = max / c;
                if hi < max {
                    parts.push(goose_ir::binary(
                        x.clone(),
                        BinaryOp::Gt,
                        signed_literal_expr(dt, hi),
                    ));
                }
                let lo = min / c;
                if lo > min {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Lt,
                        signed_literal_expr(dt, lo),
                    ));
                }
            } else if c < -1 {
                let lo = max / c;
                if lo > min {
                    parts.push(goose_ir::binary(
                        x.clone(),
                        BinaryOp::Lt,
                        signed_literal_expr(dt, lo),
                    ));
                }
                let hi = min / c;
                if hi < max {
                    parts.push(goose_ir::binary(
                        x,
                        BinaryOp::Gt,
                        signed_literal_expr(dt, hi),
                    ));
                }
            }
        }
        _ => unreachable!(),
    }
    combine_or(parts)
}

fn unsigned_op_const_overflow(
    x: Expr,
    op: BinaryOp,
    c: u128,
    const_on_left: bool,
    dt: &DataType,
    max: u128,
) -> Expr {
    match op {
        BinaryOp::Add => {
            if c == 0 {
                lit(false)
            } else {
                goose_ir::binary(x, BinaryOp::Gt, unsigned_literal_expr(dt, max - c))
            }
        }
        BinaryOp::Sub if !const_on_left => {
            if c == 0 {
                lit(false)
            } else {
                goose_ir::binary(x, BinaryOp::Lt, unsigned_literal_expr(dt, c))
            }
        }
        BinaryOp::Sub => {
            if c == max {
                lit(false)
            } else {
                goose_ir::binary(x, BinaryOp::Gt, unsigned_literal_expr(dt, c))
            }
        }
        BinaryOp::Mul => {
            if c <= 1 {
                lit(false)
            } else {
                goose_ir::binary(x, BinaryOp::Gt, unsigned_literal_expr(dt, max / c))
            }
        }
        _ => unreachable!(),
    }
}
