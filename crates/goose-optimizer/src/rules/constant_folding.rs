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
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::map_expr_children;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::transform_plan_exprs;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::SubtreePassTag;
use crate::support::bindings::is_small_literal;
use crate::support::bindings::memo_node_expr_schema;
use crate::support::bindings::skip_trivial_expr_node;
use crate::support::bindings::total;

/// Evaluates constant expressions via 1-row `FuncRegistry` evaluation and simplifies
/// boolean/arithmetic algebraic identities.
pub struct ConstantFolding;

impl OptimizerRule for ConstantFolding {
    fn name(&self) -> &'static str {
        "ConstantFolding"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::ConstantFolding)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (res, out_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            goose_ir::memo::ScopeId::EMPTY,
            Some((SubtreePassTag::ConstantFolding as u8, false)),
            goose_ir::memo::PlanFeatures::EMPTY,
            &mut |node, node_id, child_ids, memo, _scope, _env| {
                if skip_trivial_expr_node(&node)
                    || matches!(&node, LogicalPlan::TableScan(spec) if spec.filters.is_empty())
                {
                    return Ok((Transformed::no(node), Some(node_id)));
                }
                let schema = memo_node_expr_schema(&node, node_id, child_ids, memo);
                let res = transform_plan_exprs(node, &mut |expr| simplify(expr, &schema, true))?;
                let out_id = if res.transformed {
                    Some(memo.intern_with_children(&res.data, child_ids))
                } else {
                    Some(node_id)
                };
                Ok((res, out_id))
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}

fn fold_bounded(node: &Expr) -> Option<Expr> {
    let mut oversized = |e: &Expr| matches!(e, Expr::Literal(value) if !is_small_literal(value));
    let too_large = match node {
        Expr::Case { .. } | Expr::Try(_) => node.any_expr(&mut oversized),
        _ => node.any_child(oversized),
    };
    if too_large {
        return None;
    }
    FuncRegistry::get()
        .eval_constant_expr(node)
        .filter(is_small_literal)
        .map(Expr::Literal)
}

#[stacksafe::stacksafe]
fn fold_tree(
    mut expr: Expr,
    fold: &mut impl FnMut(Expr) -> Result<Transformed<Expr>, goose_ir::IrError>,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    // Let the registry select the arm before visiting any results.
    if matches!(expr, Expr::Case { .. }) {
        if let Some(value) = fold_bounded(&expr) {
            return Ok(Transformed::yes(value));
        }
        if expr.intrinsic_properties().can_constant_fold() {
            // Preserve a failing constant and its guards for runtime evaluation.
            return Ok(Transformed::no(expr));
        }
    }
    let mut changed = false;
    if let Expr::Case {
        operand,
        when_then,
        else_expr,
        ..
    } = &mut expr
    {
        let mut visit = |child: &mut Expr| {
            let result = fold_tree(child.take(), fold)?;
            changed |= result.transformed;
            *child = result.data;
            Ok::<_, goose_ir::IrError>(())
        };
        // A row-dependent CASE can still contain unreachable arms.
        if let Some(base) = operand {
            visit(base)?;
        }
        let mut fallback = else_expr.as_deref_mut();
        for (when, then) in when_then {
            visit(when)?;
            let guard = match (operand.as_deref(), &*when) {
                (None, Expr::Literal(v)) => Some(*v == ScalarValue::Boolean(true)),
                (Some(base @ Expr::Literal(_)), Expr::Literal(_)) => {
                    fold_bounded(&base.clone().eq(when.clone()))
                        .map(|e| matches!(e, Expr::Literal(ScalarValue::Boolean(true))))
                }
                _ => None,
            };
            match guard {
                Some(false) => continue,
                Some(true) => {
                    fallback = Some(then);
                    break;
                }
                None => visit(then)?,
            }
        }
        if let Some(value) = fallback {
            visit(value)?;
        }
    } else {
        let children = map_expr_children(expr, |child| fold_tree(child, fold))?;
        changed = children.transformed;
        expr = children.data;
    }
    let mut result = fold(expr)?;
    result.transformed |= changed;
    Ok(result)
}

/// Folds `x AND TRUE`, `x OR FALSE` and their absorbing counterparts. AND and OR
/// evaluate left to right, so `x AND FALSE` folds to FALSE only when `x` cannot fail.
fn fold_boolean_identity(
    op: BinaryOp,
    left: &mut Expr,
    right: &mut Expr,
    schema: &goose_ir::Schema,
) -> Option<Expr> {
    let (identity, absorb) = match op {
        BinaryOp::And => (true, false),
        BinaryOp::Or => (false, true),
        _ => return None,
    };
    if matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(left.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(right.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
        || (matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
            && total(left, schema))
    {
        return Some(Expr::Literal(ScalarValue::Boolean(absorb)));
    }
    None
}

// A filter can split AND and drop NULL rows before evaluating the right
// operand. Check the whole logical subtree once before applying De Morgan.
fn can_push_not(inner: &Expr, schema: &Schema) -> bool {
    match inner {
        Expr::BinaryExpr {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => total(inner, schema),
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => total(expr, schema),
        _ => true,
    }
}

#[stacksafe::stacksafe]
fn push_not(inner: &mut Expr) -> Option<Expr> {
    match inner {
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => {
            return Some(goose_function::check::coerce_to(
                expr.take(),
                &goose_ir::DataType::Boolean,
            ));
        }
        Expr::IsNull(e) => return Some(Expr::IsNotNull(Box::new(e.take()))),
        Expr::IsNotNull(e) => return Some(Expr::IsNull(Box::new(e.take()))),
        Expr::InList { negated, .. } | Expr::Between { negated, .. } => *negated = !*negated,
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            *op = match *op {
                BinaryOp::And | BinaryOp::Or => {
                    for child in [left, right] {
                        **child = push_not(child)
                            .unwrap_or_else(|| goose_ir::unary(UnaryOp::Not, child.take()));
                    }
                    if *op == BinaryOp::And {
                        BinaryOp::Or
                    } else {
                        BinaryOp::And
                    }
                }
                BinaryOp::Eq => BinaryOp::NotEq,
                BinaryOp::NotEq => BinaryOp::Eq,
                BinaryOp::IsDistinctFrom => BinaryOp::IsNotDistinctFrom,
                BinaryOp::IsNotDistinctFrom => BinaryOp::IsDistinctFrom,
                // OrderedF32, OrderedF64 and mixed integer/float comparisons
                // place NaN last, so the ordered pairs are complements too.
                BinaryOp::Lt => BinaryOp::GtEq,
                BinaryOp::LtEq => BinaryOp::Gt,
                BinaryOp::Gt => BinaryOp::LtEq,
                BinaryOp::GtEq => BinaryOp::Lt,
                _ => return None,
            };
        }
        _ => return None,
    }
    Some(inner.take())
}

pub(crate) fn fold_expr(
    expr: Expr,
    schema: &goose_ir::Schema,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    // Local callers fold constants while translating predicates. Leave the
    // predicate shape intact for their own matching and deduplication.
    simplify(expr, schema, false)
}

pub(crate) fn simplify(
    expr: Expr,
    schema: &Schema,
    normalize_not: bool,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    let effective_type = |e: &Expr| match e.get_type() {
        goose_ir::DataType::Null => e.data_type(schema).unwrap_or(goose_ir::DataType::Null),
        ty => ty,
    };
    let orig_ty = effective_type(&expr);
    // Only a nested rewrite can expose a new literal to a parent.
    let original = expr
        .any_child(|e| e.any_child(|_| true))
        .then(|| expr.clone());
    let result = fold_tree(expr, &mut |mut node| {
        let all_lit = match &node {
            Expr::Try(_) => true,
            Expr::ScalarFunction { args, .. } if args.is_empty() => false,
            Expr::InList { list, .. } if list.is_empty() => false,
            Expr::BinaryExpr { .. }
            | Expr::UnaryExpr { .. }
            | Expr::Cast { .. }
            | Expr::TryCast { .. }
            | Expr::Between { .. }
            | Expr::ScalarFunction { .. }
            | Expr::InList { .. } => !node.any_child(|e| !matches!(e, Expr::Literal(_))),
            _ => false,
        };
        if all_lit && let Some(folded) = fold_bounded(&node) {
            return Ok(Transformed::yes(folded));
        }
        match &mut node {
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if all_lit {
                    return Ok(Transformed::no(node));
                }
                // Algebraic & 3-valued boolean identities
                if let Some(folded) = fold_boolean_identity(*op, left, right, schema) {
                    return Ok(Transformed::yes(folded));
                }
                if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
                    let op = *op;
                    let identity = if op == BinaryOp::Mul {
                        is_one_lit
                    } else {
                        is_zero_lit
                    };
                    let operand_is_left = if identity(right) {
                        Some(true)
                    } else if op != BinaryOp::Sub && identity(left) {
                        Some(false)
                    } else {
                        None
                    };
                    if let (Some(is_left), Ok(left_type), Ok(right_type)) = (
                        operand_is_left,
                        left.data_type(schema),
                        right.data_type(schema),
                    ) {
                        let result_type =
                            goose_ir::decimal::arithmetic_type(&left_type, op, &right_type);
                        let operand_type = if is_left { &left_type } else { &right_type };
                        // `-0.0 + 0` is `+0.0`, so a float sum keeps its zero operand.
                        let signed_zero = op == BinaryOp::Add && operand_type.is_float();
                        if result_type.as_ref() == Some(operand_type) && !signed_zero {
                            return Ok(Transformed::yes(if is_left {
                                left.take()
                            } else {
                                right.take()
                            }));
                        }
                    }
                }
                Ok(Transformed::no(node))
            }
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr,
                ..
            } => {
                if (normalize_not
                    || matches!(
                        expr.as_ref(),
                        Expr::UnaryExpr {
                            op: UnaryOp::Not,
                            ..
                        }
                    ))
                    && can_push_not(expr, schema)
                    && let Some(result) = push_not(expr)
                {
                    return Ok(Transformed::yes(result));
                }
                Ok(Transformed::no(node))
            }
            Expr::Case {
                operand: None,
                when_then,
                else_expr,
                data_type,
            } => {
                // Exposing a fallible scalar AND can split it into filters
                // that skip evaluation on NULL rows.
                let reachable = |(when, _): &(Expr, Expr)| {
                    !matches!(
                        when,
                        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
                    )
                };
                let survivor = match when_then.iter().find(|arm| reachable(arm)) {
                    Some((Expr::Literal(ScalarValue::Boolean(true)), result)) => Some(result),
                    None => else_expr.as_deref(),
                    _ => None,
                };
                if survivor.is_some_and(|e| !total(e, schema)) {
                    return Ok(Transformed::no(node));
                }
                let before = when_then.len();
                when_then.retain(reachable);
                if let Some(i) = when_then
                    .iter()
                    .position(|(when, _)| matches!(when, Expr::Literal(ScalarValue::Boolean(true))))
                {
                    *else_expr = Some(Box::new(when_then[i].1.take()));
                    when_then.truncate(i);
                }
                if when_then.is_empty() {
                    let result = else_expr
                        .take()
                        .map(|e| *e)
                        .unwrap_or_else(|| Expr::Literal(ScalarValue::Null(data_type.clone())));
                    return Ok(Transformed::yes(
                        if result.data_type(schema).is_ok_and(|t| t == *data_type) {
                            result
                        } else {
                            goose_ir::cast(result, data_type.clone())
                        },
                    ));
                }
                let changed = before != when_then.len();
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args,
                data_type,
            } => {
                // Fallible arguments are evaluated only on rows still missing a value.
                let before = args.len();
                let skip = args
                    .iter()
                    .take_while(|e| matches!(e, Expr::Literal(v) if v.is_null()))
                    .count();
                args.drain(..skip);
                if let Some(i) = args
                    .iter()
                    .position(|e| matches!(e, Expr::Literal(v) if !v.is_null()))
                {
                    args.truncate(i + 1);
                }
                if args.is_empty() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Null(
                        data_type.clone(),
                    ))));
                }
                if args.len() == 1
                    && total(&args[0], schema)
                    && args[0].data_type(schema).is_ok_and(|t| t == *data_type)
                {
                    return Ok(Transformed::yes(args[0].take()));
                }
                let changed = before != args.len();
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            Expr::IsNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            Expr::IsNotNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        !v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        }
    })?;
    // A newly literal argument can change its parent's bound signature.
    if result.transformed {
        if effective_type(&result.data) != orig_ty {
            return match original {
                Some(original) => Ok(Transformed::no(original)),
                None => Ok(Transformed::yes(goose_function::check::coerce_to(
                    result.data,
                    &orig_ty,
                ))),
            };
        }
        if let Some(original) = original
            && !crate::verify::expr_preserves_derived_types(&result.data)
            && crate::verify::expr_preserves_derived_types(&original)
        {
            return Ok(Transformed::no(original));
        }
    }
    Ok(result)
}

fn is_zero_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(0) | ScalarValue::Int64(0))
    )
}

fn is_one_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(1) | ScalarValue::Int64(1))
    )
}
