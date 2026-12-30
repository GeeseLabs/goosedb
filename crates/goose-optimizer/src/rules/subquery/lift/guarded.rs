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

//! Guarded expression subquery lifting and fusible scalar-aggregate classification.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::map_expr_children;
use goose_ir::next_column_id;
use goose_ir::unary;

use crate::algebra::expr_with_subqueries_infallible;
use crate::rules::constant_folding::fold_expr;
use crate::rules::subquery::Kind;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_subquery;

fn total_scalar(expr: &Expr, schema: &Schema) -> bool {
    !expr.any_expr(&mut |node| {
        matches!(node, Expr::OuterColumn { .. } | Expr::Aggregate { .. }) || is_subquery(node)
    }) && crate::support::bindings::total(expr, schema)
}

/// Returns the canonical base scan of an uncorrelated, guaranteed-single-row,
/// infallible scalar aggregate subquery that `MergeSameTableAggregates` can fuse
/// with sibling scalar aggregates over the same scan.
fn fusible_infallible_scalar_agg_source(mut plan: &LogicalPlan) -> Option<LogicalPlan> {
    if has_parent_reference(plan) {
        return None;
    }
    while let LogicalPlan::Project { input, exprs, .. } = plan {
        let schema = input.schema_ref();
        if exprs
            .iter()
            .any(|e| crate::support::bindings::slot(e, &schema).is_none())
        {
            return None;
        }
        plan = input;
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        ..
    } = plan
    else {
        return None;
    };
    if !group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let input_schema = input.schema_ref();
    for aggr in aggr_exprs {
        let Expr::Aggregate {
            func,
            args,
            filter: None,
            order_by,
            ..
        } = aggr
        else {
            return None;
        };
        if func.is_extended() || !order_by.is_empty() {
            return None;
        }
        let infallible_agg = match (func, args.as_slice()) {
            (AggFunc::Count, [] | [_]) => true,
            (AggFunc::Avg | AggFunc::Min | AggFunc::Max, [_]) => true,
            (AggFunc::Sum, [arg]) => {
                matches!(arg.get_type(), DataType::Float32 | DataType::Float64)
            }
            _ => false,
        };
        if !infallible_agg {
            return None;
        }
        if !args.iter().all(|arg| total_scalar(arg, &input_schema)) {
            return None;
        }
    }
    let mut source = input.as_ref();
    while let LogicalPlan::Filter { input, predicate } = source {
        if !total_scalar(predicate, &input.schema_ref()) {
            return None;
        }
        source = input;
    }
    let LogicalPlan::TableScan(scan) = source else {
        return None;
    };
    let full_schema = crate::support::bindings::scan_schema(scan);
    if scan.limit.is_none()
        && scan.key_sets.is_empty()
        && scan.filters.iter().all(|f| total_scalar(f, &full_schema))
    {
        crate::support::bindings::canonical(&LogicalPlan::TableScan(TableScanSpec::new(
            &scan.table_name,
            scan.schema.clone(),
        )))
    } else {
        None
    }
}

pub(crate) fn collect_shared_scalar_agg_sources<'a>(
    exprs: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<LogicalPlan> {
    let mut counts = HashMap::<LogicalPlan, usize>::new();
    for expr in exprs {
        expr.any_expr(&mut |node| {
            if let Expr::ScalarSubquery(sub) = node
                && let Some(source) = fusible_infallible_scalar_agg_source(sub)
            {
                *counts.entry(source).or_default() += 1;
            }
            false
        });
    }
    counts
        .into_iter()
        .filter_map(|(source, count)| (count >= 2).then_some(source))
        .collect()
}

/// What lifting an expression's subqueries asks of a conditionally evaluated
/// site: an `AND`/`OR` right operand, a `CASE`, or a later `COALESCE` argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubqueryGuardPolicy {
    /// No subquery to lift.
    Free,
    /// Only infallible scalar aggregates sharing a scan with a sibling, which may
    /// run unconditionally so that `MergeSameTableAggregates` can fuse them.
    Fusible,
    /// Some subquery must run only on the rows that reach it.
    Required,
}

impl SubqueryGuardPolicy {
    pub fn classify(expr: &Expr, shared_sources: &HashSet<LogicalPlan>) -> Self {
        let mut policy = Self::Free;
        expr.any_expr(&mut |node| {
            if !is_subquery(node) {
                return false;
            }
            let fusible = matches!(node, Expr::ScalarSubquery(sub)
                if fusible_infallible_scalar_agg_source(sub)
                    .is_some_and(|s| shared_sources.contains(&s)));
            policy = if fusible {
                Self::Fusible
            } else {
                Self::Required
            };
            !fusible
        });
        policy
    }

    /// Whether the site must build a mask, given whether one is already active.
    pub fn needs_mask(self, masked: bool) -> bool {
        self == Self::Required || (masked && self == Self::Fusible)
    }
}

/// `value` on the rows `guard` selects and NULL elsewhere.
fn masked(guard: Option<&Expr>, value: Expr) -> Expr {
    match guard {
        Some(mask) => {
            let null = lit(ScalarValue::Null(value.get_type()));
            conditional(mask.clone(), value, null)
        }
        None => value,
    }
}

// CASE evaluates arms in order. Drop statically unreachable subqueries before
// lifting them would add an unconditional cardinality check to the input.
fn simplify_case(mut node: Expr) -> Result<Transformed<Expr>, IrError> {
    let Expr::Case {
        operand,
        when_then,
        else_expr,
        data_type,
    } = &mut node
    else {
        return Ok(Transformed::no(node));
    };
    let mut changed = false;
    let mut keep = Vec::new();
    for (when, then) in std::mem::take(when_then) {
        let comparison;
        let guard = if let Some(base) = operand.as_deref() {
            comparison = base.clone().eq(when.clone());
            &comparison
        } else {
            &when
        };
        let guard = fold_expr(guard.clone(), &Schema::empty())?.data;
        match guard {
            Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_)) => changed = true,
            Expr::Literal(ScalarValue::Boolean(true)) => {
                *else_expr = Some(Box::new(then));
                changed = true;
                break;
            }
            _ => keep.push((when, then)),
        }
    }
    *when_then = keep;
    if when_then.is_empty() {
        let value = else_expr
            .take()
            .map(|v| *v)
            .unwrap_or_else(|| lit(ScalarValue::Null(data_type.clone())));
        return Ok(Transformed::yes(cast(value, data_type.clone())));
    }
    Ok(Transformed {
        data: node,
        transformed: changed,
    })
}

impl Rewrite {
    pub(crate) fn expr(&mut self, e: Expr, input: &mut LogicalPlan) -> Result<Expr, IrError> {
        self.guarded_expr(e, input, None)
    }

    /// An aggregate reads its arguments only for rows its FILTER keeps, so a
    /// subquery in an argument is evaluated under that condition.
    pub(crate) fn aggregate_expr(
        &mut self,
        mut e: Expr,
        input: &mut LogicalPlan,
    ) -> Result<Expr, IrError> {
        let target = &mut e;
        if let Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } = target
            && self.guard_filtered_arguments(args, order_by, filter, input)?
        {
            return Ok(e);
        }
        self.expr(e, input)
    }

    /// Lifts subqueries in the arguments of an aggregate or window function with a
    /// FILTER clause so they run only for rows the FILTER keeps. Returns whether
    /// the expression was rewritten.
    pub(crate) fn guard_filtered_arguments(
        &mut self,
        args: &mut [Expr],
        order_by: &mut [goose_ir::SortExpr],
        filter: &mut Option<Box<Expr>>,
        input: &mut LogicalPlan,
    ) -> Result<bool, IrError> {
        let Some(filter) = filter else {
            return Ok(false);
        };
        if !args
            .iter()
            .chain(order_by.iter().map(|key| &key.expr))
            .any(|arg| arg.any_expr(&mut is_subquery))
        {
            return Ok(false);
        }
        let condition = self.expr(filter.take(), input)?;
        let selected = self.guard_slot(input, conditional(condition, lit(true), lit(false)))?;
        for arg in args.iter_mut() {
            *arg = self.guarded_expr(arg.take(), input, Some(&selected))?;
        }
        for key in order_by.iter_mut() {
            key.expr = self.guarded_expr(key.expr.take(), input, Some(&selected))?;
        }
        **filter = selected;
        Ok(true)
    }

    pub(crate) fn guard_slot(
        &mut self,
        input: &mut LogicalPlan,
        value: Expr,
    ) -> Result<Expr, IrError> {
        let mut schema = input.schema();
        let mut exprs: Vec<_> = schema.fields.iter().map(col_ref).collect();
        let field = value
            .to_named_field(&schema, self.fresh())?
            .with_id(next_column_id());
        let reference = col_ref(&field);
        schema.fields.push(field);
        exprs.push(value);
        *input = LogicalPlan::Project {
            input: Box::new(input.take()),
            exprs,
            schema,
        };
        Ok(reference)
    }

    #[stacksafe::stacksafe]
    pub(crate) fn guarded_expr(
        &mut self,
        e: Expr,
        input: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> Result<Expr, IrError> {
        if !e.any_expr(&mut is_subquery) {
            return Ok(e);
        }
        let mut node = simplify_case(e)?.data;
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut node
            && op.is_logical()
            && !expr_with_subqueries_infallible(right, &input.schema_ref(), &mut self.safe_ctes)
            && (self.guard_policy(right).needs_mask(false)
                || (*op == BinaryOp::And && left.nullable(&input.schema_ref())))
        {
            let absorb = *op == BinaryOp::Or;
            let right_has_subquery = self.guard_policy(right).needs_mask(false);
            let mut value = self.guarded_expr(left.take(), input, guard)?;
            if matches!(&value, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb) {
                return Ok(value);
            }
            // Materialize the left operand once, only on active rows. UNKNOWN
            // still needs the right operand for both AND and OR.
            value = masked(guard, value);
            **left = self.guard_slot(input, value)?;
            let active = conditional(left.as_ref().clone().eq(lit(absorb)), lit(false), lit(true));
            let active = match guard {
                Some(mask) => mask.clone().and(active),
                None => active,
            };
            if !right_has_subquery {
                // Plain fallible RHS after a nullable LHS under AND: keep `FALSE` and outer-mask
                // short-circuiting while ensuring `FilterExec` still evaluates `right` on
                // `UNKNOWN`.
                let rhs = self.guarded_expr(right.take(), input, guard)?;
                let lhs = left.as_ref().clone();
                return Ok(conditional(active, rhs.and(lhs.clone()), lhs));
            }
            let mask = self.guard_slot(input, active)?;
            **right = self.guarded_expr(right.take(), input, Some(&mask))?;
            return Ok(node);
        }
        // An unguarded CASE with only fusible subqueries falls through to the plain
        // child lift, without guard projects or LeftSemi barriers.
        if matches!(node, Expr::Case { .. })
            && self.guard_policy(&node).needs_mask(guard.is_some())
            && let Expr::Case {
                operand,
                when_then,
                else_expr,
                data_type,
            } = &mut node
        {
            // Each mask is always TRUE or FALSE, including a NULL WHEN result.
            // Materializing it once preserves evaluation order across successive joins.
            let base = if let Some(base) = operand.take() {
                let value = self.guarded_expr(*base, input, guard)?;
                Some(self.guard_slot(input, masked(guard, value))?)
            } else {
                None
            };
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let mut arms = Vec::new();
            for (when, then) in std::mem::take(when_then) {
                let when = self.guarded_expr(when, input, Some(&remaining))?;
                let condition = match &base {
                    Some(base) => base.clone().eq(when),
                    None => when,
                };
                let matches = conditional(condition, lit(true), lit(false));
                let selected =
                    self.guard_slot(input, conditional(remaining.clone(), matches, lit(false)))?;
                let then = self.guarded_expr(then, input, Some(&selected))?;
                remaining =
                    self.guard_slot(input, remaining.and(unary(UnaryOp::Not, selected.clone())))?;
                arms.push((selected, then));
            }
            let fallback = else_expr
                .take()
                .map(|e| self.guarded_expr(*e, input, Some(&remaining)).map(Box::new))
                .transpose()?;
            return Ok(Expr::Case {
                operand: None,
                when_then: arms,
                else_expr: fallback,
                data_type: data_type.clone(),
            });
        }
        if let Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Coalesce,
            args,
            ..
        } = &mut node
            && args
                .iter()
                .skip(1)
                .any(|a| self.guard_policy(a).needs_mask(guard.is_some()))
        {
            // COALESCE reads an argument only where every earlier one is NULL.
            let mut remaining = guard.cloned().unwrap_or_else(|| lit(true));
            let last = args.len() - 1;
            for (i, arg) in args.iter_mut().enumerate() {
                let scope = if i == 0 { guard } else { Some(&remaining) };
                let value = self.guarded_expr(arg.take(), input, scope)?;
                if i == last {
                    *arg = value;
                    break;
                }
                let null = lit(ScalarValue::Null(value.get_type()));
                let slot = self.guard_slot(input, conditional(remaining.clone(), value, null))?;
                remaining = self.guard_slot(input, remaining.and(is_null(slot.clone())))?;
                *arg = slot;
            }
            return Ok(node);
        }
        let mut node = map_expr_children(node, |e| {
            self.guarded_expr(e, input, guard).map(Transformed::yes)
        })?
        .data;
        let (inner, kind, negative, probe) = match &mut node {
            Expr::ScalarSubquery(p) => (p.take(), Kind::Scalar, false, None),
            Expr::Exists { subquery, negated } => (subquery.take(), Kind::Exists, *negated, None),
            Expr::InSubquery {
                expr,
                subquery,
                negated,
                comparison,
            } => {
                if *comparison == goose_ir::BinaryOp::Eq {
                    // Mark joins evaluate probe keys before the residual guard.
                    let mut probe = expr.take();
                    if let Some(mask) = guard
                        && !probe.is_infallible()
                    {
                        let null = lit(ScalarValue::Null(probe.get_type()));
                        probe = conditional(mask.clone(), probe, null);
                    }
                    (subquery.take(), Kind::In, *negated, Some(probe))
                } else if !has_parent_reference(subquery) {
                    return self.summarize_quantified(
                        input,
                        expr.take(),
                        subquery.take(),
                        *comparison,
                        *negated,
                        guard,
                    );
                } else {
                    let probe = self.guard_slot(input, masked(guard, expr.take()))?;
                    let field = probe.to_field(&input.schema())?;
                    let outer = Expr::OuterColumn {
                        id: field.id,
                        qualifier: field.qualifier,
                        name: field.name,
                        data_type: field.data_type,
                        nullable: field.nullable,
                        depth: 1,
                    };
                    let mut right = self.lift_subquery_ctes(subquery.take(), input, guard)?;
                    if let Some(mask) = guard {
                        right = self.guard_evaluation(right, input, mask)?;
                    }
                    let schema = right.schema_ref();
                    let value = col_ref(schema.field(0));
                    let cmp = goose_function::check::type_check_expr(
                        goose_ir::binary(outer, *comparison, value),
                        &schema,
                    )
                    .map_err(|error| IrError::invalid_sql(error.to_string()))?;
                    let cmp_field = cmp
                        .to_named_field(&schema, self.fresh())?
                        .with_id(next_column_id());
                    (
                        LogicalPlan::Project {
                            input: Box::new(right),
                            exprs: vec![cmp],
                            schema: Schema::new(vec![cmp_field]),
                        },
                        Kind::In,
                        *negated,
                        Some(lit(true)),
                    )
                }
            }
            _ => return Ok(node),
        };
        if kind == Kind::Scalar
            && matches!(
                guard,
                None | Some(Expr::Literal(ScalarValue::Boolean(true)))
            )
            && let Some(value) = self.scalar_window(input, &inner)
        {
            return Ok(value);
        }
        let (join, value) =
            self.attach_selected(input.take(), inner, kind, negative, probe, (false, guard))?;
        *input = join;
        Ok(value)
    }
}
