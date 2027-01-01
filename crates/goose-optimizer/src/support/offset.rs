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

use std::cell::RefCell;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::UnaryOp;
use goose_ir::domain::DomainCut;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::NumericBound;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::properties::expr_proven_numeric_bound;

use crate::algebra::column_bounds_in_scope;
use crate::algebra::expr_bounds_in_scope;
use crate::rules::predicate_pushdown::JoinColumns;
use crate::rules::predicate_pushdown::JoinSide;
use crate::support::bindings::slot;

const MAX_ADDITIVE_TERMS: usize = 16;

/// Cheap pre-filter for whether `expr` (or a conjunct inside it) is an exact
/// integer equality with additive/subtractive/negated structure worth separating
/// across a join boundary.
pub(crate) fn has_additive_equality(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => has_additive_equality(left) || has_additive_equality(right),
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            let dt = left.get_type();
            dt.is_integer()
                && right.get_type() == dt
                && (is_additive_node(left) || is_additive_node(right))
        }
        _ => false,
    }
}

fn is_additive_node(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::BinaryExpr {
            op: BinaryOp::Add | BinaryOp::Sub,
            ..
        } | Expr::UnaryExpr {
            op: UnaryOp::Neg,
            ..
        }
    )
}

fn collect_additive_terms<'a>(
    expr: &'a Expr,
    positive: bool,
    dt: &DataType,
    out: &mut Vec<(bool, &'a Expr)>,
) -> bool {
    if out.len() >= MAX_ADDITIVE_TERMS {
        return false;
    }
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Add,
            right,
            ..
        } if left.get_type() == *dt && right.get_type() == *dt => {
            collect_additive_terms(left, positive, dt, out)
                && collect_additive_terms(right, positive, dt, out)
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Sub,
            right,
            ..
        } if left.get_type() == *dt && right.get_type() == *dt => {
            collect_additive_terms(left, positive, dt, out)
                && collect_additive_terms(right, !positive, dt, out)
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: inner,
            ..
        } if inner.get_type() == *dt => collect_additive_terms(inner, !positive, dt, out),
        _ => {
            out.push((positive, expr));
            true
        }
    }
}

fn build_additive_expr(terms: &[(bool, &Expr)], dt: &DataType) -> Option<Expr> {
    let mut ordered = Vec::with_capacity(terms.len());
    for &t in terms {
        if t.0 {
            ordered.push(t);
        }
    }
    for &t in terms {
        if !t.0 {
            ordered.push(t);
        }
    }
    let (&(first_pos, first_expr), rest) = ordered.split_first()?;
    let mut acc = if first_pos {
        first_expr.clone()
    } else if dt.is_signed_integer() {
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(first_expr.clone()),
            data_type: dt.clone(),
        }
    } else {
        return None;
    };
    for &(pos, term) in rest {
        acc = Expr::BinaryExpr {
            left: Box::new(acc),
            op: if pos { BinaryOp::Add } else { BinaryOp::Sub },
            right: Box::new(term.clone()),
            data_type: dt.clone(),
        };
    }
    Some(acc)
}

pub(crate) struct BoundsCtx<'a> {
    pub(crate) scope: ScopeId,
    pub(crate) env: &'a CteEnv<'a>,
    pub(crate) stats: Option<&'a dyn StatisticsProvider>,
    pub(crate) memo: &'a mut PlanMemo,
}

fn expr_bounded_over_join(
    expr: &Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    columns: &JoinColumns,
    ctx: &mut BoundsCtx<'_>,
) -> bool {
    if matches!(expr, Expr::Column { .. }) {
        return true;
    }
    let left_len = columns.left_len();
    let merged = columns.merged_schema();
    let scope = ctx.scope;
    let env = ctx.env;
    let stats = ctx.stats;
    let cell = RefCell::new(&mut *ctx.memo);
    matches!(
        expr_numeric_bound(expr, merged, false, &|col_slot| {
            let mut guard = cell.borrow_mut();
            if col_slot < left_len {
                column_bounds_in_scope(left, col_slot, scope, env, stats, &mut guard)
            } else {
                column_bounds_in_scope(right, col_slot - left_len, scope, env, stats, &mut guard)
            }
        }),
        Some(NumericBound::Integer(..))
    )
}

/// Rearrange an exact integer additive equality whose operands mix columns from
/// both join inputs (e.g. `t3.i5 = e.i5 - d.i5` -> `t3.i5 + d.i5 = e.i5` or
/// `a.x - b.y = 5` -> `a.x = b.y + 5`) into a separated `left_expr = right_expr`
/// equality when both the original and rewritten expressions are proven
/// overflow-free.
pub(crate) fn separate_additive_equality(
    predicate: &Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    columns: &JoinColumns,
    ctx: &mut BoundsCtx<'_>,
) -> Option<Expr> {
    let Expr::BinaryExpr {
        left: lhs,
        op: BinaryOp::Eq,
        right: rhs,
        ..
    } = predicate
    else {
        return None;
    };
    let dt = lhs.get_type();
    if !dt.is_integer() || rhs.get_type() != dt {
        return None;
    }
    if !(is_additive_node(lhs) || is_additive_node(rhs)) || columns.equijoin(predicate).is_some() {
        return None;
    }

    let mut terms = Vec::new();
    if !collect_additive_terms(lhs, true, &dt, &mut terms)
        || !collect_additive_terms(rhs, false, &dt, &mut terms)
    {
        return None;
    }

    let mut left_terms = Vec::new();
    let mut right_terms = Vec::new();
    let mut const_terms = Vec::new();
    for (pos, term) in terms {
        match columns.side(term) {
            JoinSide::Left => left_terms.push((pos, term)),
            JoinSide::Right => right_terms.push((!pos, term)),
            JoinSide::Neither => {
                if matches!(term, Expr::Literal(v) if v.as_integer() == Some(0)) {
                    continue;
                }
                const_terms.push((!pos, term));
            }
            JoinSide::Both | JoinSide::Unresolved => return None,
        }
    }
    if left_terms.is_empty() || right_terms.is_empty() {
        return None;
    }
    right_terms.extend(const_terms);

    let neg_only_before = usize::from(!left_terms.iter().any(|(p, _)| *p))
        + usize::from(!right_terms.iter().any(|(p, _)| *p));
    let neg_only_after = usize::from(!left_terms.iter().any(|(p, _)| !*p))
        + usize::from(!right_terms.iter().any(|(p, _)| !*p));
    if neg_only_after < neg_only_before {
        for (p, _) in &mut left_terms {
            *p = !*p;
        }
        for (p, _) in &mut right_terms {
            *p = !*p;
        }
    }

    let new_lhs = build_additive_expr(&left_terms, &dt)?;
    let new_rhs = build_additive_expr(&right_terms, &dt)?;
    if columns.side(&new_lhs) != JoinSide::Left || columns.side(&new_rhs) != JoinSide::Right {
        return None;
    }

    // Prove both the original and rearranged expressions cannot overflow so the
    // rewrite neither suppresses nor introduces arithmetic errors.
    if !expr_bounded_over_join(lhs, left, right, columns, ctx)
        || !expr_bounded_over_join(rhs, left, right, columns, ctx)
    {
        return None;
    }
    if (!matches!(new_lhs, Expr::Column { .. })
        && !matches!(
            expr_bounds_in_scope(&new_lhs, left, ctx.scope, ctx.env, ctx.stats, ctx.memo),
            Some(NumericBound::Integer(..))
        ))
        || (!matches!(new_rhs, Expr::Column { .. })
            && !matches!(
                expr_bounds_in_scope(&new_rhs, right, ctx.scope, ctx.env, ctx.stats, ctx.memo),
                Some(NumericBound::Integer(..))
            ))
    {
        return None;
    }

    Some(Expr::BinaryExpr {
        left: Box::new(new_lhs),
        op: BinaryOp::Eq,
        right: Box::new(new_rhs),
        data_type: DataType::Boolean,
    })
}

pub(crate) fn safe_equality(
    predicate: &Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    columns: &JoinColumns,
    ctx: &mut BoundsCtx<'_>,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = predicate
    else {
        return false;
    };
    if a.get_type() != b.get_type() || !a.get_type().is_integer() {
        return false;
    }
    [a, b].into_iter().all(|expr| {
        let input = match columns.side(expr) {
            JoinSide::Left => left,
            JoinSide::Right => right,
            _ => return false,
        };
        matches!(expr.as_ref(), Expr::Column { .. })
            || matches!(
                expr_bounds_in_scope(expr, input, ctx.scope, ctx.env, ctx.stats, ctx.memo),
                Some(NumericBound::Integer(..))
            )
    })
}

pub(crate) fn may_invert(predicate: &Expr, schema: &Schema, exprs: &[Expr]) -> bool {
    let output = match predicate {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            if matches!(**right, Expr::Literal(_)) {
                left
            } else {
                right
            }
        }
        Expr::Between { expr, .. } => expr,
        _ => return false,
    };
    let Some(i) = slot(output, schema) else {
        return false;
    };
    let dt = &schema.field(i).data_type;
    let Some(expr) = exprs.get(i) else {
        return false;
    };
    match expr {
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            ..
        } if dt.is_integer() => {
            matches!((&**left, &**right), (_, Expr::Literal(_)))
                || (*op == BinaryOp::Add && matches!((&**left, &**right), (Expr::Literal(_), _)))
        }
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::DateAdd,
            args,
            data_type: DataType::Date32,
        } if *dt == DataType::Date32 => matches!(
            args.as_slice(),
            [
                Expr::Literal(ScalarValue::Utf8(unit)),
                Expr::Literal(ScalarValue::Int64(_)),
                _,
            ] if unit == "day"
        ),
        _ => false,
    }
}

pub(crate) fn inverse(
    predicate: &Expr,
    schema: &Schema,
    exprs: &[Expr],
    input: &LogicalPlan,
    props: &LogicalProperties,
) -> Option<Expr> {
    let output = match predicate {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            if matches!(**right, Expr::Literal(_)) {
                left
            } else {
                right
            }
        }
        Expr::Between { expr, .. } => expr,
        _ => return None,
    };
    let i = slot(output, schema)?;
    let dt = &schema.field(i).data_type;
    let expr = exprs.get(i)?;
    let source = input.schema_ref();
    let (column, delta) = match expr {
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            ..
        } if dt.is_integer() => {
            let (column, v) = match (&**left, &**right) {
                (col, Expr::Literal(v)) => (col, v),
                (Expr::Literal(v), col) if *op == BinaryOp::Add => (col, v),
                _ => return None,
            };
            if expr.data_type(&source).ok()? != *dt
                || v.data_type() != *dt
                || expr_proven_numeric_bound(expr, &source, props, false).is_none()
            {
                return None;
            }
            let n = v.as_integer()?;
            (
                column,
                if *op == BinaryOp::Sub {
                    n.checked_neg()?
                } else {
                    n
                },
            )
        }
        _ if *dt == DataType::Date32 => date_offset(expr, &source, props)?,
        _ => return None,
    };
    if source.field(slot(column, &source)?).data_type != *dt {
        return None;
    }
    let invert = |e: &Expr| {
        let Expr::Literal(v) = e else { return None };
        if v.data_type() != *dt {
            return None;
        }
        Some(Expr::Literal(match v {
            ScalarValue::Date32(d) => {
                ScalarValue::Date32(i32::try_from(i128::from(*d) - delta).ok()?)
            }
            _ => ScalarValue::from_integer(v.as_integer()?.checked_sub(delta)?, dt).ok()?,
        }))
    };
    Some(match predicate {
        Expr::BinaryExpr { left, op, .. } if matches!(**left, Expr::Literal(_)) => {
            goose_ir::binary(column.clone(), op.flip_comparison()?, invert(left)?)
        }
        Expr::BinaryExpr { op, right, .. } => goose_ir::binary(column.clone(), *op, invert(right)?),
        Expr::Between {
            low, high, negated, ..
        } => Expr::Between {
            expr: Box::new(column.clone()),
            low: Box::new(invert(low)?),
            high: Box::new(invert(high)?),
            negated: *negated,
        },
        _ => return None,
    })
}

pub(crate) fn date_offset<'a>(
    expr: &'a Expr,
    source: &Schema,
    props: &LogicalProperties,
) -> Option<(&'a Expr, i128)> {
    // The binder lowers date +/- integer to a day offset.
    let Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::DateAdd,
        args,
        data_type: DataType::Date32,
    } = expr
    else {
        return None;
    };
    let [
        Expr::Literal(ScalarValue::Utf8(unit)),
        Expr::Literal(ScalarValue::Int64(n)),
        col,
    ] = args.as_slice()
    else {
        return None;
    };
    if unit != "day" {
        return None;
    }
    let delta = i128::from(*n);
    let ranges = props.domain(slot(col, source)?)?.ranges();
    let (DomainCut::Before(ScalarValue::Date32(lo)), DomainCut::After(ScalarValue::Date32(hi))) =
        (ranges.first()?.start(), ranges.last()?.end())
    else {
        return None;
    };
    for day in [lo, hi] {
        i32::try_from(i128::from(*day) + delta).ok()?;
    }
    Some((col, delta))
}
