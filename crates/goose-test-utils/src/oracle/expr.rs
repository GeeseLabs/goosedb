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

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;

use crate::TestUtilError;
use crate::oracle::OracleScope;
use crate::oracle::eval_oracle_in;
use crate::oracle::scalar_ref;

fn bind_oracle_outer(
    plan: &LogicalPlan,
    schema: &Schema,
    row: &[ScalarValue],
    depth: usize,
) -> exn::Result<LogicalPlan, TestUtilError> {
    use goose_ir::IrError;
    use goose_ir::Transformed;
    use goose_ir::transform_expr_up;
    use goose_ir::transform_plan_exprs;
    use goose_ir::transform_plan_up;
    Ok(transform_plan_up(plan.clone(), &mut |p| {
        transform_plan_exprs(p, &mut |e| {
            transform_expr_up(e, &mut |mut node| {
                let mut changed = false;
                match &mut node {
                    Expr::OuterColumn {
                        id,
                        qualifier,
                        name,
                        depth: d,
                        ..
                    } if *d == depth => {
                        let idx = schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .ok_or_else(|| IrError::ColumnNotFound(name.clone()))?;
                        node = Expr::Literal(row[idx].clone());
                        changed = true;
                    }
                    Expr::ScalarSubquery(p) => {
                        **p = bind_oracle_outer(p, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    Expr::Exists { subquery, .. } | Expr::InSubquery { subquery, .. } => {
                        **subquery = bind_oracle_outer(subquery, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    _ => {}
                }
                Ok(if changed {
                    Transformed::yes(node)
                } else {
                    Transformed::no(node)
                })
            })
        })
    })
    .map_err(TestUtilError::from_ir)?
    .data)
}

pub fn eval_oracle_expr(
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    eval_expr(None, expr, schema, row)
}

fn scalar_boolean(value: &ScalarValue) -> exn::Result<Option<bool>, TestUtilError> {
    match value {
        ScalarValue::Boolean(value) => Ok(Some(*value)),
        ScalarValue::Null(_) => Ok(None),
        _ => exn::bail!(TestUtilError::type_mismatch("Expected Boolean")),
    }
}

fn scalar_unary(op: UnaryOp, value: ScalarValue) -> exn::Result<ScalarValue, TestUtilError> {
    let data_type = value.data_type();
    if value.is_null() {
        return Ok(ScalarValue::Null(if op == UnaryOp::Not {
            DataType::Boolean
        } else {
            data_type
        }));
    }
    match (op, value) {
        (UnaryOp::Not, ScalarValue::Boolean(value)) => Ok(ScalarValue::Boolean(!value)),
        (UnaryOp::Neg, ScalarValue::Float32(value)) => Ok(ScalarValue::Float32(-value)),
        (UnaryOp::Neg, ScalarValue::Float64(value)) => Ok(ScalarValue::Float64(-value)),
        (UnaryOp::Neg, ScalarValue::Decimal128(value, p, s)) => {
            let negated = value
                .checked_neg()
                .ok_or_else(|| TestUtilError::overflow("Decimal negation overflow"))?;
            goose_ir::decimal::checked(negated, p, s).map_err(TestUtilError::from_ir)
        }
        (UnaryOp::Neg, value) if data_type.is_signed_integer() => {
            ScalarValue::from_integer(-value.as_integer().unwrap(), &data_type)
                .map_err(TestUtilError::from_ir)
        }
        (UnaryOp::BitNot, value) if data_type.is_integer() => {
            let bits = data_type.integer_bits().unwrap();
            let value = !value.as_integer().unwrap();
            let value = if data_type.is_unsigned_integer() {
                value & ((1i128 << bits) - 1)
            } else {
                value
            };
            ScalarValue::from_integer(value, &data_type).map_err(TestUtilError::from_ir)
        }
        (_, value) => exn::bail!(TestUtilError::type_mismatch(format!(
            "Unsupported unary operand {value} for {op}"
        ))),
    }
}

fn scalar_integer_binary(
    op: BinaryOp,
    a: i128,
    b: i128,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    let bits = data_type.integer_bits().unwrap();
    let signed = data_type.is_signed_integer();
    let overflow = || TestUtilError::overflow("Integer arithmetic overflow");
    let result = match op {
        Add => a + b,
        Sub => a - b,
        Mul => a.checked_mul(b).ok_or_else(overflow)?,
        IntDiv | Mod => {
            if b == 0 {
                exn::bail!(TestUtilError::division_by_zero(if op == IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            if op == IntDiv && signed && a == -(1i128 << (bits - 1)) && b == -1 {
                exn::bail!(overflow());
            }
            if op == IntDiv { a / b } else { a % b }
        }
        BitAnd => a & b,
        BitOr => a | b,
        BitXor => a ^ b,
        ShiftLeft | ShiftRight => {
            let shift = u32::try_from(b)
                .ok()
                .filter(|&n| n < bits)
                .ok_or_else(overflow)?;
            if op == ShiftRight {
                a >> shift
            } else {
                let modulus = 1i128 << bits;
                let shifted = (a << shift) & (modulus - 1);
                if signed && shifted >= modulus / 2 {
                    shifted - modulus
                } else {
                    shifted
                }
            }
        }
        _ => unreachable!("integer arithmetic or bitwise operation"),
    };
    ScalarValue::from_integer(result, data_type).map_err(TestUtilError::from_ir)
}

fn scalar_binary(
    op: BinaryOp,
    left: &ScalarValue,
    right: &ScalarValue,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    if op.is_logical() {
        let lhs = scalar_boolean(left)?;
        let rhs = scalar_boolean(right)?;
        let result = match (op, lhs, rhs) {
            (And, Some(false), _) | (And, _, Some(false)) => Some(false),
            (Or, Some(true), _) | (Or, _, Some(true)) => Some(true),
            (_, Some(a), Some(_)) => Some(a),
            _ => None,
        };
        return Ok(result.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean));
    }
    if op.is_distinct_comparison() {
        let equal = if left.is_null() || right.is_null() {
            left.is_null() && right.is_null()
        } else {
            left.sql_partial_cmp(right)
                .ok_or_else(|| TestUtilError::type_mismatch("Incomparable DISTINCT operands"))?
                .is_eq()
        };
        return Ok(ScalarValue::Boolean(equal == (op == IsNotDistinctFrom)));
    }
    if op.is_comparison() {
        if left.is_null() || right.is_null() {
            return Ok(ScalarValue::Null(DataType::Boolean));
        }
        let Some(ord) = left.sql_partial_cmp(right) else {
            exn::bail!(TestUtilError::type_mismatch(format!(
                "Cannot compare {left} and {right}"
            )));
        };
        return Ok(ScalarValue::Boolean(match op {
            Eq => ord.is_eq(),
            NotEq => ord.is_ne(),
            Lt => ord.is_lt(),
            LtEq => ord.is_le(),
            Gt => ord.is_gt(),
            GtEq => ord.is_ge(),
            _ => unreachable!("comparison operation"),
        }));
    }

    let dt = if *data_type == DataType::Null {
        goose_ir::decimal::arithmetic_type(&left.data_type(), op, &right.data_type())
            .ok_or_else(|| TestUtilError::type_mismatch("Incompatible arithmetic operands"))?
    } else {
        data_type.clone()
    };
    if left.is_null() || right.is_null() {
        return Ok(ScalarValue::Null(dt));
    }
    if op == Div
        && let (Some(a), Some(b)) = (left.as_integer(), right.as_integer())
    {
        return goose_ir::decimal::integer_division(a, b)
            .map(ScalarValue::Float64)
            .map_err(TestUtilError::from_ir);
    }
    if op == Div
        && goose_ir::decimal::coefficient(left).is_some()
        && goose_ir::decimal::coefficient(right).is_some_and(|(c, _)| c == 0)
    {
        exn::bail!(TestUtilError::division_by_zero("Division by zero"));
    }
    if let DataType::Decimal(p, s) = dt {
        let coefficient = |value: &ScalarValue| {
            goose_ir::decimal::coefficient(value)
                .ok_or_else(|| TestUtilError::type_mismatch("Expected fixed-point operand"))
        };
        let result =
            goose_ir::decimal::fixed_arithmetic(coefficient(left)?, op, coefficient(right)?, p, s)
                .map_err(TestUtilError::from_ir)?;
        return Ok(ScalarValue::Decimal128(result, p, s));
    }

    let a = left.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    let b = right.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    if dt.is_integer() {
        return scalar_integer_binary(op, a.as_integer().unwrap(), b.as_integer().unwrap(), &dt);
    }
    macro_rules! float_arithmetic {
        ($a:expr, $b:expr) => {
            match op {
                Add => $a + $b,
                Sub => $a - $b,
                Mul => $a * $b,
                Div => $a / $b,
                Mod => $a % $b,
                _ => exn::bail!(TestUtilError::type_mismatch("Expected float arithmetic")),
            }
        };
    }
    match (a, b) {
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
            Ok(ScalarValue::Float32(float_arithmetic!(a, b)))
        }
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
            Ok(ScalarValue::Float64(float_arithmetic!(a, b)))
        }
        _ => exn::bail!(TestUtilError::type_mismatch("Expected numeric operands")),
    }
}

#[stacksafe::stacksafe]
pub(crate) fn eval_expr(
    scope: Option<OracleScope<'_>>,
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    match expr {
        Expr::Exists { subquery, negated } => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle_in(
                &plan,
                scope.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            Ok(ScalarValue::Boolean(*negated == rows.is_empty()))
        }
        Expr::ScalarSubquery(subquery) => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle_in(
                &plan,
                scope.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            match rows.as_slice() {
                [] => Ok(ScalarValue::Null(
                    subquery.schema().field(0).data_type.clone(),
                )),
                [one] => Ok(one[0].clone()),
                _ => Err(
                    TestUtilError::invalid_sql("Scalar subquery returned more than one row").into(),
                ),
            }
        }
        Expr::InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            let probe = eval_expr(scope, expr, schema, row)?;
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let mut unknown = false;
            for item in eval_oracle_in(
                &plan,
                scope.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )? {
                let result = scalar_binary(*comparison, &probe, &item[0], &DataType::Boolean)?;
                unknown |= result.is_null();
                if result == ScalarValue::Boolean(true) {
                    return Ok(ScalarValue::Boolean(!negated));
                }
            }
            Ok(if unknown {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(*negated)
            })
        }
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    TestUtilError::invalid_sql(format!(
                        "Oracle: column '{name}' not found in {schema}"
                    ))
                })?;
            Ok(row[idx].clone())
        }
        Expr::Literal(sv) => Ok(sv.clone()),
        // Integer, float-to-integer and text-to-number casts use the reference rules; all other
        // casts use `ScalarValue::cast_to`, which the engine shares.
        Expr::Cast { expr, data_type } => {
            scalar_ref::cast(&eval_expr(scope, expr, schema, row)?, data_type)
        }
        Expr::TryCast { expr, data_type } => Ok(scalar_ref::cast(
            &eval_expr(scope, expr, schema, row)?,
            data_type,
        )
        .unwrap_or_else(|_| ScalarValue::Null(data_type.clone()))),
        Expr::Try(inner) => {
            let data_type = inner.data_type(schema).map_err(TestUtilError::from_ir)?;
            match eval_expr(scope, inner, schema, row) {
                Err(error) if error.code.is_try_recoverable() => Ok(ScalarValue::Null(data_type)),
                result => result,
            }
        }
        Expr::IsNull(e) => Ok(ScalarValue::Boolean(
            eval_expr(scope, e, schema, row)?.is_null(),
        )),
        Expr::IsNotNull(e) => Ok(ScalarValue::Boolean(
            !eval_expr(scope, e, schema, row)?.is_null(),
        )),
        Expr::UnaryExpr { op, expr, .. } => scalar_unary(*op, eval_expr(scope, expr, schema, row)?),
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let lv = eval_expr(scope, left, schema, row)?;
            if matches!(
                (op, &lv),
                (BinaryOp::And, ScalarValue::Boolean(false))
                    | (BinaryOp::Or, ScalarValue::Boolean(true))
            ) {
                return Ok(lv);
            }
            let rv = eval_expr(scope, right, schema, row)?;
            scalar_binary(*op, &lv, &rv, data_type)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval_expr(scope, expr, schema, row)?;
            let lo = eval_expr(scope, low, schema, row)?;
            let hi = eval_expr(scope, high, schema, row)?;
            let ge = scalar_binary(BinaryOp::GtEq, &v, &lo, &DataType::Boolean)?;
            let le = scalar_binary(BinaryOp::LtEq, &v, &hi, &DataType::Boolean)?;
            let res = scalar_binary(BinaryOp::And, &ge, &le, &DataType::Boolean)?;
            if *negated {
                scalar_unary(UnaryOp::Not, res)
            } else {
                Ok(res)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr(scope, expr, schema, row)?;
            if list.is_empty() {
                return Ok(ScalarValue::Boolean(*negated));
            }
            if v.is_null() {
                return Ok(ScalarValue::Null(DataType::Boolean));
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr(scope, item, schema, row)?;
                if iv.is_null() {
                    saw_null = true;
                } else if v.sql_partial_cmp(&iv).is_some_and(|o| o.is_eq()) {
                    return Ok(ScalarValue::Boolean(!*negated));
                }
            }
            if saw_null {
                Ok(ScalarValue::Null(DataType::Boolean))
            } else {
                Ok(ScalarValue::Boolean(*negated))
            }
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let op_v = match operand {
                Some(op) => Some(eval_expr(scope, op, schema, row)?),
                None => None,
            };
            for (w, t) in when_then {
                let wv = eval_expr(scope, w, schema, row)?;
                let matched = match &op_v {
                    Some(ov) => {
                        !ov.is_null()
                            && !wv.is_null()
                            && ov.sql_partial_cmp(&wv).is_some_and(|o| o.is_eq())
                    }
                    None => matches!(wv, ScalarValue::Boolean(true)),
                };
                if matched {
                    return eval_expr(scope, t, schema, row);
                }
            }
            match else_expr {
                Some(el) => eval_expr(scope, el, schema, row),
                None => Ok(ScalarValue::Null(data_type.clone())),
            }
        }
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args,
            data_type,
        } => {
            for arg in args {
                let value = eval_expr(scope, arg, schema, row)?;
                if !value.is_null() {
                    return if *data_type == DataType::Null {
                        Ok(value)
                    } else {
                        value
                            .cast_to(data_type)
                            .map_err(|e| TestUtilError::from(e).into())
                    };
                }
            }
            Ok(ScalarValue::Null(data_type.clone()))
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let values = args
                .iter()
                .map(|a| eval_expr(scope, a, schema, row))
                .collect::<exn::Result<Vec<_>, TestUtilError>>()?;
            let dt = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(schema).map_err(TestUtilError::from_ir)?
            };
            if let Some(result) = scalar_ref::reference_scalar(*func, &values, &dt)? {
                return Ok(result);
            }
            // Functions and argument types without a reference share the engine's kernels.
            // The `scalar_ref` tests list which binder-produced inputs still reach this path.
            FuncRegistry::get()
                .eval_scalar_func(*func, &values, &dt)
                .map_err(TestUtilError::from_function)
        }
        other => {
            Err(TestUtilError::invalid_sql(format!("Oracle unsupported expr: {other}")).into())
        }
    }
}
