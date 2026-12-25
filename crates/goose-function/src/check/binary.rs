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

//! Type checking for binary operators, comparisons, `BETWEEN`, `IN`, and `CASE`.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::UnaryOp;

use crate::check::InputSite;
use crate::check::coerce_in_place;
use crate::check::coerce_to;
use crate::check::common_super_type;
use crate::check::try_coerce_literal;
use crate::common_type::common_type;
use crate::error::FunctionError;

fn widen_float32_for_exact_cmp(expr: Expr) -> Expr {
    if expr.get_type() == DataType::Float32 {
        coerce_to(expr, &DataType::Float64)
    } else {
        expr
    }
}

pub(super) fn check_binary(
    l: Expr,
    op: BinaryOp,
    r: Expr,
    sites: [InputSite; 2],
) -> exn::Result<Expr, FunctionError> {
    let lt = l.get_type();
    let rt = r.get_type();

    if op.is_logical() {
        if lt != DataType::Boolean && lt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {lt}"
            )));
        }
        if rt != DataType::Boolean && rt != DataType::Null {
            exn::bail!(FunctionError::type_mismatch(format!(
                "{op} expects Boolean, got {rt}"
            )));
        }
        return Ok(Expr::BinaryExpr {
            left: Box::new(coerce_to(l, &DataType::Boolean)),
            op,
            right: Box::new(coerce_to(r, &DataType::Boolean)),
            data_type: DataType::Boolean,
        });
    }

    if op.is_arithmetic() || op.is_bitwise() {
        // Date arithmetic rewrites (shared by SQL & DataFrame):
        // - DATE +/- (INT | NULL) -> DATEADD('day', +/-n, date)
        // - (INT | NULL) + DATE   -> DATEADD('day', n, date)
        // - (DATE | NULL) - DATE  -> CAST(l AS BIGINT) - CAST(r AS BIGINT)
        if matches!(op, BinaryOp::Add | BinaryOp::Sub) {
            if lt == DataType::Date32 && (rt.is_integer() || rt == DataType::Null) {
                let count_i64 = coerce_to(r, &DataType::Int64);
                let n = if op == BinaryOp::Sub {
                    Expr::UnaryExpr {
                        op: UnaryOp::Neg,
                        expr: Box::new(count_i64),
                        data_type: DataType::Int64,
                    }
                } else {
                    count_i64
                };
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), n, l],
                    data_type: DataType::Date32,
                });
            }
            if op == BinaryOp::Add
                && (lt.is_integer() || lt == DataType::Null)
                && rt == DataType::Date32
            {
                let count_i64 = coerce_to(l, &DataType::Int64);
                return Ok(Expr::ScalarFunction {
                    func: ScalarFunc::DateAdd,
                    args: vec![Expr::Literal(ScalarValue::Utf8("day".into())), count_i64, r],
                    data_type: DataType::Date32,
                });
            }
            if matches!(lt, DataType::Date32 | DataType::Null)
                && rt == DataType::Date32
                && op == BinaryOp::Sub
            {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Int64)),
                    op: BinaryOp::Sub,
                    right: Box::new(coerce_to(r, &DataType::Int64)),
                    data_type: DataType::Int64,
                });
            }
        }
        if lt.is_numeric() && rt.is_numeric() && lt.is_float() != rt.is_float() {
            if matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
            ) {
                // Approximate arithmetic uses DOUBLE even when the float operand is REAL.
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let exact = usize::from(lt.is_float());
            let types = [lt, rt];
            let mut error = FunctionError::type_mismatch(format!(
                "Cannot implicitly convert {} to {} for {op}. Use an explicit CAST.",
                types[exact],
                types[1 - exact]
            ));
            error.diagnostic = Some(goose_ir::TypeDiagnostic::LossyCastRequired);
            error.span = sites[exact].span;
            error.related_span = sites[1 - exact].span;
            error.conflicting_types =
                Some(Box::new([types[exact].clone(), types[1 - exact].clone()]));
            exn::bail!(error);
        }
        let binary_type_error = || {
            let bad = usize::from(lt.is_numeric() || lt == DataType::Null);
            let mut error = FunctionError::type_mismatch(format!(
                "Cannot apply binary op {op:?} to {lt:?} and {rt:?}"
            ));
            error.span = sites[bad].span.or(sites[1 - bad].span);
            error.related_span = sites[1 - bad].span;
            error.conflicting_types = Some(Box::new([lt.clone(), rt.clone()]));
            error
        };
        if lt == DataType::Null || rt == DataType::Null {
            let non_null = if lt == DataType::Null { &rt } else { &lt };
            let valid = *non_null == DataType::Null || non_null.is_numeric();
            if !valid {
                exn::bail!(binary_type_error());
            }
        }
        let result_type =
            goose_ir::decimal::arithmetic_type(&lt, op, &rt).ok_or_else(binary_type_error)?;
        // Keep the integer input types for division. The kernel distinguishes
        // integer zero from IEEE floating-point zero even when the output is DOUBLE.
        if lt == DataType::Null
            || rt == DataType::Null
            || (goose_ir::decimal::parts(&lt).is_some()
                && goose_ir::decimal::parts(&rt).is_some()
                && matches!(op, BinaryOp::Div | BinaryOp::IntDiv))
        {
            return Ok(Expr::BinaryExpr {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: result_type,
            });
        }
        // Decimal fixed-point arithmetic:
        // - A float mix produces Float64 -> explicitly cast both sides to Float64.
        // - Decimal op Int -> explicitly cast Int side to Decimal(10|19, 0) (preserving exact
        //   scale/precision derivation).
        if matches!(result_type, DataType::Decimal(..))
            || matches!(lt, DataType::Decimal(..))
            || matches!(rt, DataType::Decimal(..))
        {
            if result_type == DataType::Float64 {
                return Ok(Expr::BinaryExpr {
                    left: Box::new(coerce_to(l, &DataType::Float64)),
                    op,
                    right: Box::new(coerce_to(r, &DataType::Float64)),
                    data_type: DataType::Float64,
                });
            }
            let l_dec = if matches!(lt, DataType::Decimal(..)) {
                l
            } else if let Some((p, s)) = goose_ir::decimal::parts(&lt) {
                coerce_to(l, &DataType::Decimal(p, s))
            } else {
                l
            };
            let r_dec = if matches!(rt, DataType::Decimal(..)) {
                r
            } else if let Some((p, s)) = goose_ir::decimal::parts(&rt) {
                coerce_to(r, &DataType::Decimal(p, s))
            } else {
                r
            };
            return Ok(Expr::BinaryExpr {
                left: Box::new(l_dec),
                op,
                right: Box::new(r_dec),
                data_type: result_type,
            });
        }

        // Non-decimal arithmetic: cast operands to common result_type.
        let (lc, rc) = if lt == rt {
            (l, r)
        } else {
            (coerce_to(l, &result_type), coerce_to(r, &result_type))
        };
        return Ok(Expr::BinaryExpr {
            left: Box::new(lc),
            op,
            right: Box::new(rc),
            data_type: result_type,
        });
    }

    let (left, right) = comparison_operands(l, r, op)?;
    Ok(Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type: DataType::Boolean,
    })
}

/// Prepare comparison keys for both explicit predicates and implicit join equalities.
/// The result column of USING may have a different type from either match key.
pub fn comparison_operands(
    l: Expr,
    r: Expr,
    op: BinaryOp,
) -> exn::Result<(Expr, Expr), FunctionError> {
    let lt = l.get_type();
    let rt = r.get_type();
    if lt == rt || lt == DataType::Null || rt == DataType::Null {
        return Ok((l, r));
    }
    if lt.is_wide_integer_float_pair(&rt) || lt.is_decimal_float_pair(&rt) {
        return Ok((
            widen_float32_for_exact_cmp(l),
            widen_float32_for_exact_cmp(r),
        ));
    }

    // Lossless literal narrowing keeps column predicates eligible for pruning.
    if let Some(literal) = try_coerce_literal(&r, &lt) {
        return Ok((l, literal));
    }
    if let Some(literal) = try_coerce_literal(&l, &rt) {
        return Ok((literal, r));
    }

    let common = DataType::super_type(&lt, &rt).ok_or_else(|| {
        FunctionError::type_mismatch(format!("Cannot compare {lt} and {rt} with {op}"))
    })?;
    if matches!(common, DataType::Decimal(..))
        && (matches!(lt, DataType::Decimal(..)) || matches!(rt, DataType::Decimal(..)))
    {
        // An integer and a fractional decimal can need more than 38 digits together.
        // Keep each scale and only change the integer's physical representation.
        let decimal = |expr, ty: &DataType| match goose_ir::decimal::parts(ty) {
            Some((p, s)) if ty.is_integer() => coerce_to(expr, &DataType::Decimal(p, s)),
            _ => expr,
        };
        return Ok((decimal(l, &lt), decimal(r, &rt)));
    }
    Ok((coerce_to(l, &common), coerce_to(r, &common)))
}

pub(super) fn check_between(
    expr: Expr,
    negated: bool,
    low: Expr,
    high: Expr,
) -> exn::Result<Expr, FunctionError> {
    let et = expr.get_type();
    let lt = low.get_type();
    let ht = high.get_type();

    // Fast path: narrow both bounds losslessly to the column's exact type.
    if et != DataType::Null {
        let lo_fit = if lt == et || lt == DataType::Null {
            Some(low.clone())
        } else {
            try_coerce_literal(&low, &et)
        };
        let hi_fit = if ht == et || ht == DataType::Null {
            Some(high.clone())
        } else {
            try_coerce_literal(&high, &et)
        };
        if let (Some(lo), Some(hi)) = (lo_fit, hi_fit) {
            return Ok(Expr::Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(lo),
                high: Box::new(hi),
            });
        }
    }

    let common = common_super_type([et.clone(), lt.clone(), ht.clone()], "BETWEEN")?;
    if matches!(common, DataType::Decimal(..))
        || crate::common_type::needs_exact_bounds(&common, [&et, &lt, &ht])
    {
        return Ok(Expr::Between {
            expr: Box::new(widen_float32_for_exact_cmp(expr)),
            negated,
            low: Box::new(widen_float32_for_exact_cmp(low)),
            high: Box::new(widen_float32_for_exact_cmp(high)),
        });
    }
    Ok(Expr::Between {
        expr: Box::new(coerce_to(expr, &common)),
        negated,
        low: Box::new(coerce_to(low, &common)),
        high: Box::new(coerce_to(high, &common)),
    })
}

pub(super) fn check_in_list(
    lhs: Expr,
    list: Vec<Expr>,
    negated: bool,
    sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    let inputs = sites
        .iter()
        .zip(std::iter::once(&lhs).chain(&list))
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let common = common_type(&inputs, "IN")?;
    let lhs = coerce_to(lhs, &common);
    let list = list.into_iter().map(|e| coerce_to(e, &common)).collect();
    Ok(Expr::InList {
        expr: Box::new(lhs),
        list,
        negated,
    })
}

pub(super) fn check_case(
    mut operand: Option<Expr>,
    mut when_then: Vec<(Expr, Expr)>,
    mut else_expr: Option<Expr>,
    comparison_sites: Option<&[InputSite]>,
    result_sites: &[InputSite],
) -> exn::Result<Expr, FunctionError> {
    if let (Some(op), Some(sites)) = (operand.take(), comparison_sites) {
        let inputs = sites
            .iter()
            .zip(std::iter::once(&op).chain(when_then.iter().map(|(w, _)| w)))
            .map(|(site, expr)| site.input(expr))
            .collect::<Vec<_>>();
        let target = common_type(&inputs, "CASE operand and WHEN values")?;
        operand = Some(coerce_to(op, &target));
        for (w, _) in &mut when_then {
            coerce_in_place(w, &target);
        }
    } else {
        for (c, _) in &when_then {
            let ct = c.get_type();
            if ct != DataType::Boolean && ct != DataType::Null {
                exn::bail!(FunctionError::type_mismatch(format!(
                    "CASE WHEN condition expects Boolean, got {ct}"
                )));
            }
        }
    }

    let results = when_then.iter().map(|(_, t)| t).chain(else_expr.iter());
    let inputs = result_sites
        .iter()
        .zip(results)
        .map(|(site, e)| site.input(e))
        .collect::<Vec<_>>();
    let res_common = common_type(&inputs, "CASE")?;
    when_then = when_then
        .into_iter()
        .map(|(c, t)| (c, coerce_to(t, &res_common)))
        .collect();
    else_expr = else_expr.map(|el| coerce_to(el, &res_common));

    Ok(Expr::Case {
        operand: operand.map(Box::new),
        when_then,
        else_expr: else_expr.map(Box::new),
        data_type: res_common,
    })
}
