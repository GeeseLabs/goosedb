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

use std::collections::BTreeMap;
use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::is_guaranteed_single_row;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::inline_cte::wrap_or_merge_ctes;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_subquery;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

type JoinEdge = (usize, Vec<(ColumnId, ColumnId)>);
type JoinAdj = Vec<Vec<JoinEdge>>;

#[stacksafe::stacksafe]
fn estimate_leaf_rows(plan: &LogicalPlan, table_rows: &HashMap<String, f64>) -> f64 {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let base = table_rows
                .get(&scan.table_name)
                .copied()
                .unwrap_or(goose_ir::stats::cardinality::DEFAULT_BASE_ROWS);
            let mut rows = if scan.filters.is_empty() {
                base
            } else {
                (base * 0.1).max(1.0)
            };
            if let Some(lim) = scan.limit {
                rows = rows.min(lim as f64);
            }
            rows
        }
        LogicalPlan::Values { rows, .. } => rows.len() as f64,
        LogicalPlan::Filter { input, .. } => (estimate_leaf_rows(input, table_rows) * 0.1).max(1.0),
        LogicalPlan::Project { input, .. } | LogicalPlan::Sort { input, .. } => {
            estimate_leaf_rows(input, table_rows)
        }
        LogicalPlan::Limit { input, fetch, .. } => {
            let rows = estimate_leaf_rows(input, table_rows);
            fetch.map_or(rows, |f| rows.min(f as f64))
        }
        LogicalPlan::Aggregate {
            input, group_exprs, ..
        } => {
            if group_exprs.is_empty() {
                1.0
            } else {
                (estimate_leaf_rows(input, table_rows) * 0.5).max(1.0)
            }
        }
        LogicalPlan::Join { left, right, .. } => {
            estimate_leaf_rows(left, table_rows).max(estimate_leaf_rows(right, table_rows))
        }
        LogicalPlan::Union { inputs, .. } => inputs
            .iter()
            .map(|p| estimate_leaf_rows(p, table_rows))
            .sum(),
        LogicalPlan::WithCtes { body, .. } => estimate_leaf_rows(body, table_rows),
        _ => goose_ir::stats::cardinality::DEFAULT_BASE_ROWS,
    }
}

fn flatten_cross_leaves(plan: &LogicalPlan, leaves: &mut Vec<LogicalPlan>) {
    if let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        ..
    } = plan
    {
        flatten_cross_leaves(left, leaves);
        flatten_cross_leaves(right, leaves);
    } else {
        leaves.push(plan.clone());
    }
}

fn referenced_leaves(expr: &Expr, col_to_leaf: &HashMap<ColumnId, usize>) -> Option<Vec<usize>> {
    let mut leaves = Vec::new();
    let mut ok = true;
    expr.any_expr(&mut |node| {
        if let Expr::Column { id, .. } = node {
            match col_to_leaf.get(id) {
                Some(&idx) => {
                    if !leaves.contains(&idx) {
                        leaves.push(idx);
                    }
                }
                None => {
                    ok = false;
                    return true;
                }
            }
        }
        false
    });
    ok.then_some(leaves)
}

pub(crate) fn not_false_expr(expr: Expr, schema: &Schema) -> Expr {
    if !expr.nullable(schema) {
        expr
    } else {
        conditional(expr.eq(lit(false)), lit(false), lit(true))
    }
}

fn left_semi(left: LogicalPlan, right: LogicalPlan, keys: Vec<(Expr, Expr)>) -> LogicalPlan {
    let schema = left.schema();
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(keys, None),
        schema,
    }
}

fn left_anti(left: LogicalPlan, right: LogicalPlan, keys: Vec<(Expr, Expr)>) -> LogicalPlan {
    let schema = left.schema();
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: goose_ir::join_condition(keys, None),
        schema,
    }
}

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

struct PreparedCheckedTop {
    shared_base: LogicalPlan,
    distinct: bool,
    top_limit: Option<usize>,
    project_expr: Expr,
    project_field: Field,
    output_field: Field,
    out_field: Field,
}

enum PreparedLazyEval {
    Infallible {
        sub2_proj: Box<LogicalPlan>,
        out_field: Field,
    },
    CheckedTop(Box<PreparedCheckedTop>),
}

impl PreparedLazyEval {
    fn out_field(&self) -> &Field {
        match self {
            Self::Infallible { out_field, .. } => out_field,
            Self::CheckedTop(top) => &top.out_field,
        }
    }
}

struct CheckedTopSpec {
    err_pred: Expr,
    distinct: bool,
    top_limit: Option<usize>,
    project_expr: Expr,
    project_field: Field,
    output_field: Field,
    base_in: LogicalPlan,
}

enum LazyScalarKind {
    /// Internally infallible: only >1 row can fail (e.g. `SELECT DISTINCT d_month_seq FROM ...`).
    Infallible,
    /// Infallible inner `base_in`, topped only by a checked projection (and optional empty-agg
    /// `Aggregate` / `Limit(skip=0)`) whose error condition is exactly captured by `err_pred`
    /// over `base_in`'s schema (e.g. `SELECT DISTINCT d_month_seq + 1 FROM ...`).
    CheckedTop(Box<CheckedTopSpec>),
}

fn classify_lazy_scalar(sub: &LogicalPlan, scope: &mut Scope) -> Option<LazyScalarKind> {
    if sub.schema().len() != 1 {
        return None;
    }
    if plan_is_infallible_subquery_mut(sub, scope) {
        return Some(LazyScalarKind::Infallible);
    }

    let mut cur = sub;
    let mut top_limit = None;
    if let LogicalPlan::Limit { input, skip, fetch } = cur {
        if *skip != 0 {
            return None;
        }
        top_limit = *fetch;
        cur = input;
    }

    let output_field = cur.schema().field(0).clone();
    let (distinct, project_expr, project_field, base_in) = match cur {
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            grouping_sets,
            ..
        } if aggr_exprs.is_empty() && grouping_sets.is_empty() && group_exprs.len() == 1 => {
            if let LogicalPlan::Project {
                input: proj_in,
                exprs,
                schema: proj_schema,
            } = input.as_ref()
                && exprs.len() == 1
                && matches!(
                    &group_exprs[0],
                    Expr::Column { id, .. } if *id == proj_schema.field(0).id
                )
            {
                (
                    true,
                    exprs[0].clone(),
                    proj_schema.field(0).clone(),
                    proj_in.as_ref(),
                )
            } else {
                (
                    true,
                    group_exprs[0].clone(),
                    output_field.clone(),
                    input.as_ref(),
                )
            }
        }
        LogicalPlan::Project {
            input: proj_in,
            exprs,
            schema: proj_schema,
        } if exprs.len() == 1 => (
            false,
            exprs[0].clone(),
            proj_schema.field(0).clone(),
            proj_in.as_ref(),
        ),
        _ => return None,
    };

    if !plan_is_infallible_subquery_mut(base_in, scope) {
        return None;
    }
    let err_pred = checked_expr_error_predicate(&project_expr, &base_in.schema())?;
    Some(LazyScalarKind::CheckedTop(Box::new(CheckedTopSpec {
        err_pred,
        distinct,
        top_limit,
        project_expr,
        project_field,
        output_field,
        base_in: base_in.clone(),
    })))
}

/// Inspects an uncorrelated `IN` or `EXISTS` subquery (`subquery`) and returns all nested
/// uncorrelated scalar subqueries that can be guarded lazily iff every other expression and
/// operator in `subquery` is infallible.
fn collect_nested_lazy_scalars(
    subquery: &LogicalPlan,
    scope: &mut Scope,
) -> Option<Vec<(LogicalPlan, LazyScalarKind)>> {
    let mut collected: Vec<(LogicalPlan, LazyScalarKind)> = Vec::new();
    let mut ok = true;

    fn scrub_expr(
        expr: Expr,
        scope: &mut Scope,
        collected: &mut Vec<(LogicalPlan, LazyScalarKind)>,
        ok: &mut bool,
    ) -> Expr {
        transform_expr_up(expr, &mut |mut node| {
            if !*ok {
                return Ok(Transformed::no(node));
            }
            match &mut node {
                Expr::ScalarSubquery(sub) => {
                    if is_guaranteed_single_row(sub) && plan_is_infallible_subquery_mut(sub, scope)
                    {
                        let out_dt = sub.schema().field(0).data_type.clone();
                        return Ok(Transformed::yes(Expr::OuterColumn {
                            id: goose_ir::next_column_id(),
                            qualifier: None,
                            name: "__lazy_scalar_probe".to_string(),
                            data_type: out_dt,
                            nullable: true,
                            depth: 1,
                        }));
                    }
                    if has_parent_reference(sub) {
                        *ok = false;
                        return Ok(Transformed::no(node));
                    }
                    let Some(kind) = classify_lazy_scalar(sub, scope) else {
                        *ok = false;
                        return Ok(Transformed::no(node));
                    };
                    let out_dt = sub.schema().field(0).data_type.clone();
                    collected.push(((**sub).clone(), kind));
                    // Replace with an opaque outer column of the subquery's exact type (never a
                    // `NULL` literal) so `ConstantFolding` inside `expr_is_infallible_folded`
                    // cannot fold enclosing fallible operations (`1 / sub`, `CAST(sub AS INT)`,
                    // `sub + 1`, `CASE WHEN sub IS NULL THEN 1 ELSE 1/0 END`) into constants.
                    Ok(Transformed::yes(Expr::OuterColumn {
                        id: goose_ir::next_column_id(),
                        qualifier: None,
                        name: "__lazy_scalar_probe".to_string(),
                        data_type: out_dt,
                        nullable: true,
                        depth: 1,
                    }))
                }
                Expr::InSubquery { .. } | Expr::Exists { .. } => {
                    *ok = false;
                    Ok(Transformed::no(node))
                }
                _ => Ok(Transformed::no(node)),
            }
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| {
            *ok = false;
            lit(false)
        })
    }

    fn scrub_plan(
        plan: LogicalPlan,
        scope: &mut Scope,
        collected: &mut Vec<(LogicalPlan, LazyScalarKind)>,
        ok: &mut bool,
    ) -> LogicalPlan {
        transform_plan_up(plan, &mut |mut node| {
            if !*ok {
                return Ok(Transformed::no(node));
            }
            let mut changed = false;
            match &mut node {
                LogicalPlan::Filter { predicate, .. } => {
                    if predicate.any_expr(&mut is_subquery) {
                        *predicate = scrub_expr(predicate.take(), scope, collected, ok);
                        changed = true;
                    }
                }
                LogicalPlan::Project { exprs, .. } => {
                    for e in exprs {
                        if e.any_expr(&mut is_subquery) {
                            *e = scrub_expr(e.take(), scope, collected, ok);
                            changed = true;
                        }
                    }
                }
                LogicalPlan::Join { condition, .. } => {
                    if let Some(cond) = condition
                        && cond.any_expr(&mut is_subquery)
                    {
                        *cond = scrub_expr(cond.take(), scope, collected, ok);
                        changed = true;
                    }
                }
                _ => {}
            }
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })
        .map(|t| t.data)
        .unwrap_or_else(|_| {
            *ok = false;
            LogicalPlan::Values {
                schema: Schema::new(vec![]),
                rows: vec![],
            }
        })
    }

    let scrubbed = scrub_plan(subquery.clone(), scope, &mut collected, &mut ok);
    if !ok || collected.is_empty() {
        return None;
    }
    plan_is_infallible_subquery_mut(&scrubbed, scope).then_some(collected)
}

/// How `try_lift_with_non_cross_guard` can lift a filter's first fallible
/// conjunct.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum UncorrelatedConjunctKind<'a> {
    /// Uncorrelated scalar subqueries in an otherwise infallible expression with
    /// no `AND`/`OR`, `CASE`, `EXISTS` or `IN` around them.
    Scalar,
    /// `probe IN (uncorrelated subquery)` with an infallible, subquery-free probe.
    In {
        probe: &'a Expr,
        subquery: &'a LogicalPlan,
    },
    /// `[NOT] EXISTS (uncorrelated subquery)`.
    Exists {
        subquery: &'a LogicalPlan,
        negated: bool,
    },
}

impl<'a> UncorrelatedConjunctKind<'a> {
    /// `None` when the conjunct needs the general guarded path.
    pub fn classify(expr: &'a Expr, schema: &Schema) -> Option<Self> {
        if let Expr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: probe,
            subquery,
            negated: false,
        } = expr
        {
            let liftable = !probe.any_expr(&mut is_subquery)
                && expr_is_infallible_folded(probe, schema, true)
                && !has_parent_reference(subquery);
            return liftable.then_some(Self::In { probe, subquery });
        }
        if let Expr::Exists { subquery, negated } = expr {
            return (!has_parent_reference(subquery)).then_some(Self::Exists {
                subquery,
                negated: *negated,
            });
        }
        let blocked = expr.any_expr(&mut |node| match node {
            Expr::ScalarSubquery(sub) => has_parent_reference(sub),
            Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Case { .. }
            | Expr::OuterColumn { .. } => true,
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Coalesce,
                args,
                ..
            } if args
                .iter()
                .skip(1)
                .any(|arg| arg.any_expr(&mut is_subquery)) =>
            {
                true
            }
            Expr::BinaryExpr { op, .. } => op.is_logical(),
            _ => false,
        });
        if blocked {
            return None;
        }
        // Infallible once each scalar subquery is replaced by a typed column.
        let mut fields = schema.fields.clone();
        let replaced = transform_expr_up(expr.clone(), &mut |node| match &node {
            Expr::ScalarSubquery(sub) => {
                let sub_schema = sub.schema();
                let f0 = sub_schema.fields.first().ok_or_else(one_column_error)?;
                let field = Field::new("__scalar_probe", f0.data_type.clone(), true)
                    .with_id(goose_ir::next_column_id());
                fields.push(field.clone());
                Ok(Transformed::yes(col_ref(&field)))
            }
            _ => Ok(Transformed::no(node)),
        })
        .ok()?;
        let saw_scalar = fields.len() > schema.len();
        let dummy_schema = Schema::new(fields.into_vec());
        (saw_scalar && expr_is_infallible_folded(&replaced.data, &dummy_schema, true))
            .then_some(Self::Scalar)
    }
}

/// Checks whether `expr` is an uncorrelated scalar-subquery conjunct whose outer wrapper
/// expression may itself be fallible (e.g. `CAST(d.dseq AS INT) = (SELECT ...)`).
///
/// Only permitted as the final fallible conjunct in `try_lift_with_non_cross_guard`, where no
/// later fallible conjunct depends on `UNKNOWN` rows dropped by `leading_plain`.
fn is_uncorrelated_scalar_with_fallible_outer(expr: &Expr) -> bool {
    let mut saw_scalar = false;
    let blocked = expr.any_expr(&mut |node| match node {
        Expr::ScalarSubquery(sub) => {
            saw_scalar = true;
            has_parent_reference(sub) || sub.schema().fields.len() != 1
        }
        Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::Case { .. }
        | Expr::OuterColumn { .. } => true,
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Coalesce,
            args,
            ..
        } if args
            .iter()
            .skip(1)
            .any(|arg| arg.any_expr(&mut is_subquery)) =>
        {
            true
        }
        Expr::BinaryExpr { op, .. } => op.is_logical(),
        _ => false,
    });
    saw_scalar && !blocked
}

fn expr_contains_volatile(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::ScalarFunction { func, .. } if !func.is_deterministic()
        )
    })
}

/// Validates that `leading_plain` over `leaves` forms an acyclic forest of 1- or 2-key
/// equi-joins with unique bound `ColumnId`s.
fn join_forest_is_acyclic(
    leaves: &[LogicalPlan],
    leading_plain: &[Expr],
    col_to_leaf: &HashMap<ColumnId, usize>,
) -> bool {
    let mut edge_map: BTreeMap<(usize, usize), Vec<(ColumnId, ColumnId)>> = BTreeMap::new();
    for pred in leading_plain {
        let Some(touched) = referenced_leaves(pred, col_to_leaf) else {
            return false;
        };
        match touched.as_slice() {
            [] | [_] => {}
            [_, _] => {
                let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } = pred
                else {
                    return false;
                };
                let (
                    Expr::Column {
                        id: id_l,
                        data_type: dt_l,
                        ..
                    },
                    Expr::Column {
                        id: id_r,
                        data_type: dt_r,
                        ..
                    },
                ) = (left.as_ref(), right.as_ref())
                else {
                    return false;
                };
                if dt_l != dt_r {
                    return false;
                }
                let (u, v) = (col_to_leaf[id_l], col_to_leaf[id_r]);
                let (edge, pair) = if u < v {
                    ((u, v), (*id_l, *id_r))
                } else {
                    ((v, u), (*id_r, *id_l))
                };
                let entry = edge_map.entry(edge).or_default();
                if !entry.contains(&pair) {
                    entry.push(pair);
                }
                if entry.len() > 2 {
                    return false;
                }
            }
            _ => return false,
        }
    }
    let n = leaves.len();
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (u, v) in edge_map.keys().copied() {
        adj[u].push(v);
        adj[v].push(u);
    }
    let mut seen = vec![false; n];
    for start in 0..n {
        if seen[start] {
            continue;
        }
        let mut stack = vec![(start, usize::MAX)];
        seen[start] = true;
        while let Some((u, parent)) = stack.pop() {
            for &v in &adj[u] {
                if v == parent {
                    continue;
                }
                if seen[v] {
                    return false;
                }
                seen[v] = true;
                stack.push((v, u));
            }
        }
    }
    true
}

fn one_column_error() -> IrError {
    IrError::invalid_sql("Subquery requires exactly one output column")
}

struct ScalarChainRefinement {
    scalar_ctes: Vec<(LogicalPlan, Field)>,
    rewritten: Expr,
}

struct LiftedNonCrossConjunct {
    base: LogicalPlan,
    refinement: Option<ScalarChainRefinement>,
}

impl Rewrite {
    fn limit_one_true(&mut self, plan: LogicalPlan) -> LogicalPlan {
        let field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(plan),
                exprs: vec![lit(true)],
                schema: Schema::new(vec![field]),
            }),
            skip: 0,
            fetch: Some(1),
        }
    }

    fn project_fresh_cols(
        &mut self,
        plan: LogicalPlan,
        cols: &[Field],
    ) -> (LogicalPlan, Vec<Field>) {
        let mut exprs = Vec::with_capacity(cols.len());
        let mut fields = Vec::with_capacity(cols.len());
        for col in cols {
            let fresh = Field::new(self.fresh(), col.data_type.clone(), col.nullable)
                .with_id(goose_ir::next_column_id());
            exprs.push(col_ref(col));
            fields.push(fresh);
        }
        (
            LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: Schema::new(fields.clone()),
            },
            fields,
        )
    }

    fn attach_left_mark(
        &mut self,
        left: LogicalPlan,
        right: LogicalPlan,
        keys: Vec<(Expr, Expr)>,
    ) -> (LogicalPlan, Expr) {
        let mark_field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        let mut fields = left.schema().fields.into_vec();
        fields.push(mark_field.clone());
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftMark),
            condition: goose_ir::join_condition(keys, None),
            schema: Schema::new(fields),
        };
        (join, col_ref(&mark_field))
    }

    /// Builds a `0..=1` row permission plan (with 1 non-null `Boolean` column `true`)
    /// that is non-empty iff there exists a tuple in the cross product of `leaves`
    /// where all `leading_plain` predicates evaluate to `NOT FALSE` (`TRUE` or `UNKNOWN`),
    /// using only linear-time semi/mark equi-joins (zero `Cross` joins).
    ///
    /// Returns `Ok(None)` if `leaves` / `leading_plain` is not an acyclic forest of
    /// 1- or 2-key equi-joins over `>= 2` leaves.
    fn exists_not_false_join_tree_from_leaves(
        &mut self,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        safe_ctes: &mut Scope,
        verify_infallible: bool,
    ) -> Result<Option<LogicalPlan>, IrError> {
        if leaves.len() < 2 {
            return Ok(None);
        }
        if verify_infallible {
            for leaf in leaves {
                if !plan_is_infallible_subquery_mut(leaf, safe_ctes) {
                    return Ok(None);
                }
            }
        }
        let leaves = leaves.to_vec();

        let mut col_to_leaf: HashMap<ColumnId, usize> = HashMap::new();
        let mut col_to_field: HashMap<ColumnId, Field> = HashMap::new();
        for (idx, leaf) in leaves.iter().enumerate() {
            for field in &leaf.schema().fields {
                if !field.id.is_bound() || col_to_leaf.insert(field.id, idx).is_some() {
                    return Ok(None);
                }
                col_to_field.insert(field.id, field.clone());
            }
        }

        let mut leaf_preds: Vec<Vec<Expr>> = vec![Vec::new(); leaves.len()];
        let mut edge_map: BTreeMap<(usize, usize), Vec<(ColumnId, ColumnId)>> = BTreeMap::new();
        for pred in leading_plain {
            let Some(touched) = referenced_leaves(pred, &col_to_leaf) else {
                return Ok(None);
            };
            match touched.as_slice() {
                [] => leaf_preds[0].push(pred.clone()),
                [u] => leaf_preds[*u].push(pred.clone()),
                [_, _] => {
                    let Expr::BinaryExpr {
                        left,
                        op: BinaryOp::Eq,
                        right,
                        ..
                    } = pred
                    else {
                        return Ok(None);
                    };
                    let (
                        Expr::Column {
                            id: id_l,
                            data_type: dt_l,
                            ..
                        },
                        Expr::Column {
                            id: id_r,
                            data_type: dt_r,
                            ..
                        },
                    ) = (left.as_ref(), right.as_ref())
                    else {
                        return Ok(None);
                    };
                    if dt_l != dt_r {
                        return Ok(None);
                    }
                    // Two leaves are referenced, so the columns are on different ones.
                    let (u, v) = (col_to_leaf[id_l], col_to_leaf[id_r]);
                    let (edge, pair) = if u < v {
                        ((u, v), (*id_l, *id_r))
                    } else {
                        ((v, u), (*id_r, *id_l))
                    };
                    let entry = edge_map.entry(edge).or_default();
                    if !entry.contains(&pair) {
                        entry.push(pair);
                    }
                    if entry.len() > 2 {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
        }

        // Build adjacency list, verify each connected component is acyclic (a forest),
        // and root each component at its largest estimated leaf so fact tables stay on
        // the `LIMIT 1` probe spine rather than being materialized into right-side mark CTEs.
        let n = leaves.len();
        let leaf_est: Vec<f64> = leaves
            .iter()
            .enumerate()
            .map(|(i, leaf)| {
                let rows = estimate_leaf_rows(leaf, &self.table_rows);
                if leaf_preds[i].is_empty() {
                    rows
                } else {
                    (rows * 0.1).max(1.0)
                }
            })
            .collect();
        let mut adj: JoinAdj = vec![Vec::new(); n];
        for ((u, v), pairs) in edge_map {
            let rev: Vec<(ColumnId, ColumnId)> = pairs.iter().map(|&(a, b)| (b, a)).collect();
            adj[u].push((v, pairs));
            adj[v].push((u, rev));
        }
        let mut seen = vec![false; n];
        let mut roots = Vec::new();
        let mut children: JoinAdj = vec![Vec::new(); n];
        for start in 0..n {
            if seen[start] {
                continue;
            }
            let mut component = Vec::new();
            let mut stack = vec![(start, usize::MAX)];
            seen[start] = true;
            while let Some((u, parent)) = stack.pop() {
                component.push(u);
                for (v, _) in &adj[u] {
                    if *v == parent {
                        continue;
                    }
                    if seen[*v] {
                        // Cycle detected — fail closed to existing guarded_expr.
                        return Ok(None);
                    }
                    seen[*v] = true;
                    stack.push((*v, u));
                }
            }
            let root = component
                .iter()
                .copied()
                .max_by(|&a, &b| leaf_est[a].total_cmp(&leaf_est[b]).then_with(|| b.cmp(&a)))
                .expect("non-empty connected component");
            roots.push(root);
            let mut orient_stack = vec![(root, usize::MAX)];
            while let Some((u, parent)) = orient_stack.pop() {
                for (v, pairs) in &adj[u] {
                    if *v == parent {
                        continue;
                    }
                    children[u].push((*v, pairs.clone()));
                    orient_stack.push((*v, u));
                }
            }
        }

        // Collect needed join-key columns per leaf and build fresh-ID leaf plans.
        let mut needed_cols: Vec<Vec<ColumnId>> = vec![Vec::new(); n];
        for u in 0..n {
            for (_, pairs) in &adj[u] {
                for &(cid, _) in pairs {
                    if !needed_cols[u].contains(&cid) {
                        needed_cols[u].push(cid);
                    }
                }
            }
        }

        let mut leaf_plans: Vec<Option<LogicalPlan>> = Vec::with_capacity(n);
        let mut fresh_col_map: HashMap<ColumnId, Field> = HashMap::new();
        for (i, leaf) in leaves.into_iter().enumerate() {
            let leaf_schema = leaf.schema();
            let preds = std::mem::take(&mut leaf_preds[i])
                .into_iter()
                .map(|p| not_false_expr(p, &leaf_schema))
                .collect();
            let filtered = wrap_filter(leaf, preds);
            leaf_plans.push(Some(if needed_cols[i].is_empty() {
                self.limit_one_true(filtered)
            } else {
                let cols: Vec<Field> = needed_cols[i]
                    .iter()
                    .map(|cid| col_to_field[cid].clone())
                    .collect();
                let (plan, fresh) = self.project_fresh_cols(filtered, &cols);
                fresh_col_map.extend(needed_cols[i].iter().copied().zip(fresh));
                plan
            }));
        }

        // Bottom-up reduction per connected component.
        let mut comp_guards = Vec::with_capacity(roots.len());
        for root in roots {
            let reduced =
                self.reduce_not_false_node(root, &children, &mut leaf_plans, &fresh_col_map);
            let guard = if needed_cols[root].is_empty() {
                reduced
            } else {
                self.limit_one_true(reduced)
            };
            comp_guards.push(guard);
        }

        Ok(comp_guards
            .into_iter()
            .reduce(|combined, other| left_semi(combined, other, Vec::new())))
    }

    #[stacksafe::stacksafe]
    fn reduce_not_false_node(
        &mut self,
        u: usize,
        children: &[Vec<JoinEdge>],
        leaf_plans: &mut [Option<LogicalPlan>],
        fresh_col_map: &HashMap<ColumnId, Field>,
    ) -> LogicalPlan {
        let mut u_plan = leaf_plans[u].take().expect("node visited once");
        for (v, pairs) in &children[u] {
            let mut child_plan =
                self.reduce_not_false_node(*v, children, leaf_plans, fresh_col_map);
            let keys: Vec<(&Field, &Field)> = pairs
                .iter()
                .map(|(u, c)| (&fresh_col_map[u], &fresh_col_map[c]))
                .collect();
            // Keys that cannot be NULL need no UNKNOWN tracking.
            if keys.iter().all(|(u, c)| !u.nullable && !c.nullable) {
                let (rhs, on) = self.project_keys(child_plan, &keys);
                u_plan = left_semi(u_plan, rhs, on);
                continue;
            }
            self.share_outer(&mut child_plan);
            let u_orig = u_plan.schema();
            let (marked, survive) = match keys.as_slice() {
                [key] => self.mark_one_key(u_plan, &child_plan, *key),
                [first, second] => self.mark_two_keys(u_plan, &child_plan, *first, *second),
                _ => unreachable!("edge_map caps key pairs at 2"),
            };
            let filtered = restore(wrap_filter(marked, vec![survive]), u_orig);
            let non_empty = self.limit_one_true(child_plan);
            u_plan = left_semi(filtered, non_empty, Vec::new());
        }
        u_plan
    }

    /// Projects the right column of each `(left, right)` key under a fresh name
    /// and pairs it with the left column.
    fn project_keys(
        &mut self,
        right: LogicalPlan,
        keys: &[(&Field, &Field)],
    ) -> (LogicalPlan, Vec<(Expr, Expr)>) {
        let cols: Vec<Field> = keys.iter().map(|(_, r)| (*r).clone()).collect();
        let (right, fields) = self.project_fresh_cols(right, &cols);
        let on = keys
            .iter()
            .zip(&fields)
            .map(|((l, _), r)| (col_ref(l), col_ref(r)))
            .collect();
        (right, on)
    }

    fn mark_matches(
        &mut self,
        left: LogicalPlan,
        right: LogicalPlan,
        keys: &[(&Field, &Field)],
    ) -> (LogicalPlan, Expr) {
        let (right, on) = self.project_keys(right, keys);
        self.attach_left_mark(left, right, on)
    }

    fn mark_non_empty(&mut self, left: LogicalPlan, right: LogicalPlan) -> (LogicalPlan, Expr) {
        let exists = self.limit_one_true(right);
        self.attach_left_mark(left, exists, Vec::new())
    }

    /// Marks `left` and returns the predicate keeping rows whose key comparison
    /// with some `child` row is not `FALSE`.
    fn mark_one_key(
        &mut self,
        left: LogicalPlan,
        child: &LogicalPlan,
        (u, c): (&Field, &Field),
    ) -> (LogicalPlan, Expr) {
        let (mut plan, mut survive) = self.mark_matches(left, child.clone(), &[(u, c)]);
        if u.nullable {
            survive = is_null(col_ref(u)).or(survive);
        }
        if c.nullable {
            let null_rows = wrap_filter(child.clone(), vec![is_null(col_ref(c))]);
            let (marked, has_null) = self.mark_non_empty(plan, null_rows);
            plan = marked;
            survive = has_null.or(survive);
        }
        (plan, survive)
    }

    /// [`Self::mark_one_key`] for a conjunction of two key comparisons.
    fn mark_two_keys(
        &mut self,
        left: LogicalPlan,
        child: &LogicalPlan,
        (u1, c1): (&Field, &Field),
        (u2, c2): (&Field, &Field),
    ) -> (LogicalPlan, Expr) {
        let null_rows = |cols: &[&Field]| {
            let preds = cols.iter().map(|c| is_null(col_ref(c))).collect();
            wrap_filter(child.clone(), preds)
        };
        let (p, m_both) = self.mark_matches(left, child.clone(), &[(u1, c1), (u2, c2)]);
        let (p, m_k1_c2n) = self.mark_matches(p, null_rows(&[c2]), &[(u1, c1)]);
        let (p, m_k2_c1n) = self.mark_matches(p, null_rows(&[c1]), &[(u2, c2)]);
        let (p, m_k1_any) = self.mark_matches(p, child.clone(), &[(u1, c1)]);
        let (p, m_k2_any) = self.mark_matches(p, child.clone(), &[(u2, c2)]);
        let (p, m_nn) = self.mark_non_empty(p, null_rows(&[c1, c2]));
        let (p, m_c1n) = self.mark_non_empty(p, null_rows(&[c1]));
        let (p, m_c2n) = self.mark_non_empty(p, null_rows(&[c2]));
        let survive = m_nn
            .or(is_null(col_ref(u1)).and(is_null(col_ref(u2))))
            .or(is_null(col_ref(u1)).and(m_c2n.or(m_k2_any)))
            .or(is_null(col_ref(u2)).and(m_c1n.or(m_k1_any)))
            .or(m_k1_c2n)
            .or(m_k2_c1n)
            .or(m_both);
        (p, survive)
    }

    /// Plans an uncorrelated one-column subquery so that it runs only when
    /// `permission` has a row, and renames its output.
    fn plan_permitted(
        &mut self,
        subquery: LogicalPlan,
        permission: &LogicalPlan,
    ) -> Result<(LogicalPlan, Field), IrError> {
        if subquery.schema().len() != 1 {
            return Err(one_column_error());
        }
        let planned = self.plan_unshared(subquery)?;
        let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
        let guarded = left_semi(guarded, permission.clone(), Vec::new());
        let output = guarded.schema().field(0).clone();
        let (projected, mut fields) =
            self.project_fresh_cols(guarded, std::slice::from_ref(&output));
        Ok((projected, fields.remove(0)))
    }

    fn one_row_true(&mut self) -> LogicalPlan {
        let field =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(goose_ir::next_column_id());
        LogicalPlan::Values {
            schema: Schema::new(vec![field]),
            rows: vec![vec![ScalarValue::Boolean(true)]],
        }
    }

    fn rebuild_checked_top(
        &mut self,
        input: LogicalPlan,
        distinct: bool,
        top_limit: Option<usize>,
        project_expr: &Expr,
        project_field: &Field,
        output_field: &Field,
    ) -> LogicalPlan {
        let fresh_proj = Field::new(
            self.fresh(),
            project_field.data_type.clone(),
            project_field.nullable,
        )
        .with_id(goose_ir::next_column_id());
        let mut plan = LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![project_expr.clone()],
            schema: Schema::new(vec![fresh_proj.clone()]),
        };
        if distinct {
            let fresh_out = Field::new(
                self.fresh(),
                output_field.data_type.clone(),
                output_field.nullable,
            )
            .with_id(goose_ir::next_column_id());
            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_exprs: vec![col_ref(&fresh_proj)],
                aggr_exprs: vec![],
                grouping_sets: vec![],
                default_groups: vec![],
                schema: Schema::new(vec![fresh_out]),
            };
        }
        if let Some(fetch) = top_limit {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(fetch),
            };
        }
        LogicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: Some(2),
        }
    }

    /// Prepares a lazily-guarded scalar subquery probe.
    ///
    /// Returns `(sub_ok, sub_fail, eval_source)`:
    /// - `sub_ok`: 1 row (`true`) iff the subquery is proven error-free AND returns `<= 1` row;
    /// - `sub_fail`: 1 row (`true`) iff the subquery would error or return `> 1` row;
    /// - `eval_source`: either a precomputed infallible `sub2_proj` (`Ok`) or a `CheckedTop` recipe
    ///   (`Err`) whose real evaluation must be gated by `effective_perm`.
    fn prepare_lazy_scalar(
        &mut self,
        sub: LogicalPlan,
        kind: LazyScalarKind,
    ) -> Result<(LogicalPlan, LogicalPlan, PreparedLazyEval), IrError> {
        match kind {
            LazyScalarKind::Infallible => {
                if sub.schema().len() != 1 {
                    return Err(one_column_error());
                }
                let planned = self.plan_unshared(sub)?;
                let mut sub2 = LogicalPlan::Limit {
                    input: Box::new(planned),
                    skip: 0,
                    fetch: Some(2),
                };
                self.share_outer(&mut sub2);
                let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let mut cnt_agg = LogicalPlan::Aggregate {
                    input: Box::new(sub2.clone()),
                    group_exprs: vec![],
                    aggr_exprs: vec![count_star()],
                    grouping_sets: vec![],
                    default_groups: vec![],
                    schema: Schema::new(vec![cnt_field.clone()]),
                };
                self.share_permission_outer(&mut cnt_agg);
                let ok_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_ok = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg.clone(),
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::LtEq,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![ok_field]),
                };
                let multi_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let sub_multi = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg,
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::Gt,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![multi_field]),
                };
                let out_orig = sub2.schema().field(0).clone();
                let (sub2_proj, mut sub2_fields) =
                    self.project_fresh_cols(sub2, std::slice::from_ref(&out_orig));
                let out_field = sub2_fields.remove(0).with_nullable(true);
                Ok((
                    sub_ok,
                    sub_multi,
                    PreparedLazyEval::Infallible {
                        sub2_proj: Box::new(sub2_proj),
                        out_field,
                    },
                ))
            }
            LazyScalarKind::CheckedTop(spec) => {
                let CheckedTopSpec {
                    err_pred,
                    distinct,
                    top_limit,
                    project_expr,
                    project_field,
                    output_field,
                    base_in,
                } = *spec;
                let mut shared_base = self.plan_unshared(base_in)?;
                self.share_outer(&mut shared_base);
                let mut err_probe =
                    self.limit_one_true(wrap_filter(shared_base.clone(), vec![err_pred]));
                self.share_outer(&mut err_probe);
                // Block `project_expr` when any input row would overflow so the cardinality probe
                // is 100% infallible even on overflowing inputs.
                let safe_base = left_anti(shared_base.clone(), err_probe.clone(), Vec::new());
                let safe_sub2 = self.rebuild_checked_top(
                    safe_base,
                    distinct,
                    top_limit,
                    &project_expr,
                    &project_field,
                    &output_field,
                );
                let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let cnt_agg = LogicalPlan::Aggregate {
                    input: Box::new(safe_sub2),
                    group_exprs: vec![],
                    aggr_exprs: vec![count_star()],
                    grouping_sets: vec![],
                    default_groups: vec![],
                    schema: Schema::new(vec![cnt_field.clone()]),
                };
                let multi_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let cnt_multi = LogicalPlan::Project {
                    input: Box::new(wrap_filter(
                        cnt_agg,
                        vec![goose_ir::binary(
                            col_ref(&cnt_field),
                            BinaryOp::Gt,
                            lit(1_i64),
                        )],
                    )),
                    exprs: vec![lit(true)],
                    schema: Schema::new(vec![multi_field]),
                };
                let fail_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let mut sub_fail = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: vec![err_probe, cnt_multi],
                        schema: Schema::new(vec![fail_field]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                self.share_outer(&mut sub_fail);
                let one_row = self.one_row_true();
                let sub_ok = left_anti(one_row, sub_fail.clone(), Vec::new());
                let out_field = Field::new(self.fresh(), output_field.data_type.clone(), true)
                    .with_id(goose_ir::next_column_id());
                Ok((
                    sub_ok,
                    sub_fail,
                    PreparedLazyEval::CheckedTop(Box::new(PreparedCheckedTop {
                        shared_base,
                        distinct,
                        top_limit,
                        project_expr,
                        project_field,
                        output_field,
                        out_field,
                    })),
                ))
            }
        }
    }

    fn build_scoped_permission_from_leaves(
        &mut self,
        leaves: &[LogicalPlan],
        leading_plain: &[Expr],
        filter_safe_ctes: &mut Scope,
        verify_infallible: bool,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let saved_lifted = std::mem::take(&mut self.lifted_ctes);
        let perm_opt = self.exists_not_false_join_tree_from_leaves(
            leaves,
            leading_plain,
            filter_safe_ctes,
            verify_infallible,
        )?;
        let perm_ctes = std::mem::replace(&mut self.lifted_ctes, saved_lifted);
        Ok(perm_opt.map(|mut permission| {
            if !perm_ctes.is_empty() {
                permission = wrap_or_merge_ctes(permission, perm_ctes);
            }
            permission
        }))
    }

    /// Refines `leaf` with a single-leaf scalar predicate `rewritten` (`NOT FALSE` semantics)
    /// referencing already-guarded 1-row scalar CTEs `scalar_ctes`, preserving `leaf`'s original
    /// schema and `ColumnId`s so subsequent permission trees stay acyclic without `Cross` joins.
    fn refine_guard_leaf(
        &mut self,
        leaf: LogicalPlan,
        scalar_ctes: &[(LogicalPlan, Field)],
        rewritten: &Expr,
    ) -> Result<LogicalPlan, IrError> {
        let orig_schema = leaf.schema();
        let mut plan = leaf;
        let mut remap: HashMap<ColumnId, Field> = HashMap::with_capacity(scalar_ctes.len());
        for (scalar_cte, out_field) in scalar_ctes {
            let cte_orig = scalar_cte.schema().field(0).clone();
            let (fresh_scalar, mut fresh_fields) =
                self.project_fresh_cols(scalar_cte.clone(), std::slice::from_ref(&cte_orig));
            let fresh_field = fresh_fields.remove(0).with_nullable(out_field.nullable);
            remap.insert(out_field.id, fresh_field.clone());
            let mut merged_fields = plan.schema().fields.into_vec();
            merged_fields.push(fresh_field);
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(fresh_scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: Schema::new(merged_fields),
            };
        }
        let remapped = transform_expr_up(rewritten.clone(), &mut |node| {
            if let Expr::Column { id, .. } = &node
                && let Some(fresh) = remap.get(id)
            {
                return Ok(Transformed::yes(col_ref(fresh)));
            }
            Ok(Transformed::no(node))
        })?
        .data;
        let plan_schema = plan.schema();
        let filtered = wrap_filter(plan, vec![not_false_expr(remapped, &plan_schema)]);
        Ok(restore(filtered, orig_schema))
    }

    /// Lifts one uncorrelated subquery conjunct (`Scalar`, `In`, or `Exists`) onto `base` using
    /// a non-cross permission tree built from `(guard_leaves, guard_plain)`.
    ///
    /// When `share_scalars_for_chain` is `true`, each 1-row scalar row plan is shared via a CTE
    /// and returned alongside the rewritten outer predicate so the caller can refine a single
    /// guard leaf for subsequent fallible conjuncts.
    #[stacksafe::stacksafe]
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper carries mutable rewrite state, base plan, conjunct, and guard forest"
    )]
    fn lift_one_non_cross_conjunct(
        &mut self,
        mut base: LogicalPlan,
        target: &Expr,
        kind: UncorrelatedConjunctKind<'_>,
        guard_leaves: &[LogicalPlan],
        guard_plain: &[Expr],
        verify_infallible: bool,
        share_scalars_for_chain: bool,
        filter_safe_ctes: &mut Scope,
    ) -> Result<Option<LiftedNonCrossConjunct>, IrError> {
        // Fast-path 1: `Scalar` conjunct whose scalar subqueries are all lazily guardable
        // (`Infallible` like DS06 or `CheckedTop` checked arithmetic like DS54).
        if matches!(kind, UncorrelatedConjunctKind::Scalar) {
            let mut scalar_kinds = Vec::new();
            let mut all_lazy = true;
            target.any_expr(&mut |node| {
                if let Expr::ScalarSubquery(sub) = node {
                    match classify_lazy_scalar(sub, filter_safe_ctes) {
                        Some(lazy_kind) => scalar_kinds.push(lazy_kind),
                        None => {
                            all_lazy = false;
                            return true;
                        }
                    }
                }
                false
            });
            if all_lazy && !scalar_kinds.is_empty() {
                let Some(permission) = self.build_scoped_permission_from_leaves(
                    guard_leaves,
                    guard_plain,
                    filter_safe_ctes,
                    verify_infallible,
                )?
                else {
                    return Ok(None);
                };
                let mut kind_iter = scalar_kinds.into_iter();
                let mut prepared = Vec::with_capacity(kind_iter.len());
                let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                    let Expr::ScalarSubquery(sub) = &mut node else {
                        return Ok(Transformed::no(node));
                    };
                    let lazy_kind = kind_iter.next().expect("matched scalar count");
                    let (sub_ok, sub_fail, eval) =
                        self.prepare_lazy_scalar(sub.take(), lazy_kind)?;
                    let out_field = eval.out_field().clone();
                    prepared.push((sub_ok, sub_fail, eval));
                    Ok(Transformed::yes(col_ref(&out_field)))
                })?
                .data;

                // If multiple lazily-guarded scalar subqueries appear in one conjunct, evaluate
                // `permission` at most once (gated by whether ANY subquery may fail) so
                // `permission`'s local `WithCtes` is never duplicated.
                let (shared_perm, mut single_perm) = if prepared.len() > 1 {
                    let any_field = Field::new(self.fresh(), DataType::Boolean, false)
                        .with_id(goose_ir::next_column_id());
                    let any_fail = LogicalPlan::Limit {
                        input: Box::new(LogicalPlan::Union {
                            inputs: prepared.iter().map(|(_, f, _)| f.clone()).collect(),
                            schema: Schema::new(vec![any_field]),
                        }),
                        skip: 0,
                        fetch: Some(1),
                    };
                    let mut gated = left_semi(permission, any_fail, Vec::new());
                    self.share_permission_outer(&mut gated);
                    (Some(gated), None)
                } else {
                    (None, Some(permission))
                };

                let mut shared_scalars = Vec::new();
                for (sub_ok, sub_fail, eval) in prepared {
                    let perm_source = match &shared_perm {
                        Some(shared) => shared.clone(),
                        None => single_perm.take().expect("single permission consumed once"),
                    };
                    let perm_gated = left_semi(perm_source, sub_fail, Vec::new());
                    let perm_field = Field::new(self.fresh(), DataType::Boolean, false)
                        .with_id(goose_ir::next_column_id());
                    let mut effective_perm = LogicalPlan::Limit {
                        input: Box::new(LogicalPlan::Union {
                            inputs: vec![sub_ok, perm_gated],
                            schema: Schema::new(vec![perm_field.clone()]),
                        }),
                        skip: 0,
                        fetch: Some(1),
                    };
                    let (perm_left, sub_right, out_field) = match eval {
                        PreparedLazyEval::Infallible {
                            sub2_proj,
                            out_field,
                        } => (effective_perm, *sub2_proj, out_field),
                        PreparedLazyEval::CheckedTop(top) => {
                            let PreparedCheckedTop {
                                shared_base,
                                distinct,
                                top_limit,
                                project_expr,
                                project_field,
                                output_field,
                                out_field,
                            } = *top;
                            self.share_permission_outer(&mut effective_perm);
                            let perm_orig = effective_perm.schema().field(0).clone();
                            let (perm_left, _) = self.project_fresh_cols(
                                effective_perm.clone(),
                                std::slice::from_ref(&perm_orig),
                            );
                            let guarded_base = left_semi(shared_base, effective_perm, Vec::new());
                            let real_sub2 = self.rebuild_checked_top(
                                guarded_base,
                                distinct,
                                top_limit,
                                &project_expr,
                                &project_field,
                                &output_field,
                            );
                            let real_orig = real_sub2.schema().field(0).clone();
                            let real_proj = LogicalPlan::Project {
                                input: Box::new(real_sub2),
                                exprs: vec![col_ref(&real_orig)],
                                schema: Schema::new(vec![out_field.clone()]),
                            };
                            (perm_left, real_proj, out_field)
                        }
                    };
                    let left_field = perm_left.schema().field(0).clone();
                    let single = LogicalPlan::Join {
                        left: Box::new(perm_left),
                        right: Box::new(sub_right),
                        kind: goose_ir::JoinKind::Regular(JoinType::Single),
                        condition: None,
                        schema: Schema::new(vec![left_field, out_field.clone()]),
                    };
                    let mut scalar_row = LogicalPlan::Project {
                        input: Box::new(single),
                        exprs: vec![col_ref(&out_field)],
                        schema: Schema::new(vec![out_field.clone()]),
                    };
                    if share_scalars_for_chain {
                        self.share_outer(&mut scalar_row);
                        shared_scalars.push((scalar_row.clone(), out_field.clone()));
                    }
                    let mut merged_fields = base.schema().fields.into_vec();
                    merged_fields.push(out_field);
                    base = LogicalPlan::Join {
                        left: Box::new(base.take()),
                        right: Box::new(scalar_row),
                        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                        condition: None,
                        schema: Schema::new(merged_fields),
                    };
                }
                base = wrap_filter(base, vec![rewritten.clone()]);
                let refinement = share_scalars_for_chain.then_some(ScalarChainRefinement {
                    scalar_ctes: shared_scalars,
                    rewritten,
                });
                return Ok(Some(LiftedNonCrossConjunct { base, refinement }));
            }
        }

        // Fast-path 2: `IN` / `EXISTS` conjunct whose subquery is infallible except for nested
        // uncorrelated lazy scalar subqueries (e.g. DS58 `d_date IN (SELECT ... WHERE w = (SELECT
        // ...))`). Keep `permission`'s helper CTEs scoped inside `effective_perm` so the
        // common safe path skips the outer fact-table existence check completely.
        let nested_lazy = match kind {
            UncorrelatedConjunctKind::In { subquery, .. }
            | UncorrelatedConjunctKind::Exists { subquery, .. } => {
                collect_nested_lazy_scalars(subquery, filter_safe_ctes)
            }
            UncorrelatedConjunctKind::Scalar => None,
        };
        if let Some(nested_scalars) = nested_lazy {
            let Some(permission) = self.build_scoped_permission_from_leaves(
                guard_leaves,
                guard_plain,
                filter_safe_ctes,
                verify_infallible,
            )?
            else {
                return Ok(None);
            };
            let mut probes = Vec::with_capacity(nested_scalars.len());
            for (inner_sub, lazy_kind) in nested_scalars {
                let (sub_ok, sub_fail, _) = self.prepare_lazy_scalar(inner_sub, lazy_kind)?;
                probes.push((sub_ok, sub_fail));
            }
            let (all_ok, any_fail) = if probes.len() == 1 {
                probes.pop().expect("single probe")
            } else {
                let any_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let mut any_fail = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: probes.into_iter().map(|(_, f)| f).collect(),
                        schema: Schema::new(vec![any_field]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                self.share_outer(&mut any_fail);
                let one_row = self.one_row_true();
                let all_ok = left_anti(one_row, any_fail.clone(), Vec::new());
                (all_ok, any_fail)
            };
            let perm_gated = left_semi(permission, any_fail, Vec::new());
            let perm_field = Field::new(self.fresh(), DataType::Boolean, false)
                .with_id(goose_ir::next_column_id());
            let mut effective_perm = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Union {
                    inputs: vec![all_ok, perm_gated],
                    schema: Schema::new(vec![perm_field]),
                }),
                skip: 0,
                fetch: Some(1),
            };
            self.share_permission_outer(&mut effective_perm);

            match kind {
                UncorrelatedConjunctKind::In { probe, subquery } => {
                    let (rhs, field) = self.plan_permitted(subquery.clone(), &effective_perm)?;
                    base = left_semi(base, rhs, vec![(probe.clone(), col_ref(&field))]);
                }
                UncorrelatedConjunctKind::Exists { subquery, negated } => {
                    let planned = self.plan_unshared(subquery.clone())?;
                    let guarded = self.guard_evaluation_with_permission(planned, effective_perm)?;
                    let rhs = self.limit_one_true(guarded);
                    let join_type = if negated {
                        JoinType::LeftAnti
                    } else {
                        JoinType::LeftSemi
                    };
                    let base_schema = base.schema();
                    base = LogicalPlan::Join {
                        left: Box::new(base),
                        right: Box::new(rhs),
                        kind: goose_ir::JoinKind::Regular(join_type),
                        condition: None,
                        schema: base_schema,
                    };
                }
                UncorrelatedConjunctKind::Scalar => unreachable!(),
            }
            return Ok(Some(LiftedNonCrossConjunct {
                base,
                refinement: None,
            }));
        }

        let Some(mut permission) = self.exists_not_false_join_tree_from_leaves(
            guard_leaves,
            guard_plain,
            filter_safe_ctes,
            verify_infallible,
        )?
        else {
            return Ok(None);
        };
        self.share_permission_outer(&mut permission);

        match kind {
            UncorrelatedConjunctKind::Scalar => {
                let mut shared_scalars = Vec::new();
                let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                    let Expr::ScalarSubquery(sub) = &mut node else {
                        return Ok(Transformed::no(node));
                    };
                    let (guarded_proj, rhs_field) = self.plan_permitted(sub.take(), &permission)?;
                    let out_field = rhs_field.with_nullable(true);
                    let perm_orig = permission.schema().field(0).clone();
                    let (perm_proj, perm_fields) = self
                        .project_fresh_cols(permission.clone(), std::slice::from_ref(&perm_orig));
                    let single = LogicalPlan::Join {
                        left: Box::new(perm_proj),
                        right: Box::new(guarded_proj),
                        kind: goose_ir::JoinKind::Regular(JoinType::Single),
                        condition: None,
                        schema: Schema::new(vec![perm_fields[0].clone(), out_field.clone()]),
                    };
                    let mut scalar_row = LogicalPlan::Project {
                        input: Box::new(single),
                        exprs: vec![col_ref(&out_field)],
                        schema: Schema::new(vec![out_field.clone()]),
                    };
                    if share_scalars_for_chain {
                        self.share_outer(&mut scalar_row);
                        shared_scalars.push((scalar_row.clone(), out_field.clone()));
                    }
                    let mut merged_fields = base.schema().fields.into_vec();
                    merged_fields.push(out_field.clone());
                    base = LogicalPlan::Join {
                        left: Box::new(base.take()),
                        right: Box::new(scalar_row),
                        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                        condition: None,
                        schema: Schema::new(merged_fields),
                    };
                    Ok(Transformed::yes(col_ref(&out_field)))
                })?
                .data;
                base = wrap_filter(base, vec![rewritten.clone()]);
                let refinement = share_scalars_for_chain.then_some(ScalarChainRefinement {
                    scalar_ctes: shared_scalars,
                    rewritten,
                });
                Ok(Some(LiftedNonCrossConjunct { base, refinement }))
            }
            UncorrelatedConjunctKind::In { probe, subquery } => {
                let (rhs, field) = self.plan_permitted(subquery.clone(), &permission)?;
                base = left_semi(base, rhs, vec![(probe.clone(), col_ref(&field))]);
                Ok(Some(LiftedNonCrossConjunct {
                    base,
                    refinement: None,
                }))
            }
            UncorrelatedConjunctKind::Exists { subquery, negated } => {
                let planned = self.plan_unshared(subquery.clone())?;
                let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
                let rhs = self.limit_one_true(guarded);
                let join_type = if negated {
                    JoinType::LeftAnti
                } else {
                    JoinType::LeftSemi
                };
                let base_schema = base.schema();
                base = LogicalPlan::Join {
                    left: Box::new(base),
                    right: Box::new(rhs),
                    kind: goose_ir::JoinKind::Regular(join_type),
                    condition: None,
                    schema: base_schema,
                };
                Ok(Some(LiftedNonCrossConjunct {
                    base,
                    refinement: None,
                }))
            }
        }
    }

    /// Attempts to lift a `Filter` whose leading conjuncts (possibly empty) are infallible plain
    /// equi-join or single-table predicates followed by one or more fallible uncorrelated
    /// scalar/IN/EXISTS subquery conjuncts (and any remaining infallible conjuncts) without
    /// introducing a multi-table `Cross` join.
    #[stacksafe::stacksafe]
    pub(crate) fn try_lift_with_non_cross_guard(
        &mut self,
        input: &mut LogicalPlan,
        conjuncts: &[Expr],
        original: &Schema,
        filter_safe_ctes: &mut Scope,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let Some(plain_len) = conjuncts.iter().position(|e| e.any_expr(&mut is_subquery)) else {
            return Ok(None);
        };
        let (leading_plain, rest) = conjuncts.split_at(plain_len);
        if !leading_plain
            .iter()
            .all(|e| expr_is_infallible_folded(e, original, true) && !expr_contains_volatile(e))
        {
            return Ok(None);
        }
        let Some(last_fallible_idx) = rest
            .iter()
            .rposition(|e| !expr_with_subqueries_infallible(e, original, filter_safe_ctes))
        else {
            return Ok(None);
        };

        // Pre-validate the leaf forest and the entire chain `rest[0..=last_fallible_idx]` before
        // taking `input` or emitting any lifted CTEs.
        let mut guard_leaves = Vec::new();
        flatten_cross_leaves(input, &mut guard_leaves);
        if guard_leaves.len() < 2 {
            return Ok(None);
        }
        for leaf in &guard_leaves {
            if !plan_is_infallible_subquery_mut(leaf, filter_safe_ctes)
                || leaf.volatility() == goose_ir::Volatility::Volatile
            {
                return Ok(None);
            }
        }
        let mut col_to_leaf: HashMap<ColumnId, usize> = HashMap::new();
        for (idx, leaf) in guard_leaves.iter().enumerate() {
            for field in &leaf.schema().fields {
                if !field.id.is_bound() || col_to_leaf.insert(field.id, idx).is_some() {
                    return Ok(None);
                }
            }
        }

        enum Step<'a> {
            Plain(&'a Expr),
            Subquery {
                expr: &'a Expr,
                kind: UncorrelatedConjunctKind<'a>,
                refine_leaf: Option<usize>,
            },
        }

        let mut all_plain: Vec<Expr> = leading_plain.to_vec();
        let mut steps: Vec<Step<'_>> = Vec::with_capacity(last_fallible_idx + 1);
        for (i, expr) in rest[..=last_fallible_idx].iter().enumerate() {
            let is_last = i == last_fallible_idx;
            if !expr.any_expr(&mut is_subquery) {
                if !expr_is_infallible_folded(expr, original, true) || expr_contains_volatile(expr)
                {
                    return Ok(None);
                }
                all_plain.push(expr.clone());
                steps.push(Step::Plain(expr));
                continue;
            }
            let kind = match UncorrelatedConjunctKind::classify(expr, original) {
                Some(kind) => kind,
                None if is_last
                    && is_uncorrelated_scalar_with_fallible_outer(expr)
                    && steps.iter().all(|s| matches!(s, Step::Plain(_)))
                    && all_plain.iter().all(|p| !p.nullable(original)) =>
                {
                    UncorrelatedConjunctKind::Scalar
                }
                None => return Ok(None),
            };
            let refine_leaf = if is_last {
                None
            } else {
                // Only deterministic `Scalar` conjuncts whose outer columns touch at most one
                // leaf can refine a single leaf for subsequent fallible conjuncts without
                // duplicating volatile evaluations or adding Cross joins.
                if !matches!(kind, UncorrelatedConjunctKind::Scalar) || expr_contains_volatile(expr)
                {
                    return Ok(None);
                }
                let Some(touched) = referenced_leaves(expr, &col_to_leaf) else {
                    return Ok(None);
                };
                match touched.as_slice() {
                    [] => Some(0),
                    [u] => Some(*u),
                    _ => return Ok(None),
                }
            };
            steps.push(Step::Subquery {
                expr,
                kind,
                refine_leaf,
            });
        }
        if !join_forest_is_acyclic(&guard_leaves, &all_plain, &col_to_leaf) {
            return Ok(None);
        }

        let mut guard_plain: Vec<Expr> = leading_plain.to_vec();
        let mut base = wrap_filter(input.take(), leading_plain.to_vec());
        let mut refined_any_leaf = false;
        for step in steps {
            match step {
                Step::Plain(expr) => {
                    guard_plain.push(expr.clone());
                    base = wrap_filter(base, vec![expr.clone()]);
                }
                Step::Subquery {
                    expr,
                    kind,
                    refine_leaf,
                } => {
                    let Some(LiftedNonCrossConjunct {
                        base: next_base,
                        refinement,
                    }) = self.lift_one_non_cross_conjunct(
                        base,
                        expr,
                        kind,
                        &guard_leaves,
                        &guard_plain,
                        !refined_any_leaf,
                        refine_leaf.is_some(),
                        filter_safe_ctes,
                    )?
                    else {
                        unreachable!("pre-validated join forest must build permission tree");
                    };
                    base = next_base;
                    if let (
                        Some(leaf_idx),
                        Some(ScalarChainRefinement {
                            scalar_ctes,
                            rewritten,
                        }),
                    ) = (refine_leaf, refinement)
                    {
                        let leaf = std::mem::replace(
                            &mut guard_leaves[leaf_idx],
                            LogicalPlan::Values {
                                schema: Schema::new(vec![]),
                                rows: vec![],
                            },
                        );
                        guard_leaves[leaf_idx] =
                            self.refine_guard_leaf(leaf, &scalar_ctes, &rewritten)?;
                        refined_any_leaf = true;
                    }
                }
            }
        }

        for expr in rest[last_fallible_idx + 1..].iter().cloned() {
            base = self.lift_filter_conjunct(base, expr)?;
        }
        self.changed = true;
        Ok(Some(restore(base, original.clone())))
    }
}
