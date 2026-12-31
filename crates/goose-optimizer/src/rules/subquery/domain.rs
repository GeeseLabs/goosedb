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

//! Decorrelate grouped, distinct or limited non-equality predicates over the distinct outer
//! bindings.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up_infallible;

use crate::algebra::is_guaranteed_single_row;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::subquery::Kind;
use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::has_outer;
use crate::rules::subquery::has_parent_reference;
use crate::support::bindings::wrap_filter;

/// Returns `true` when `plan` is statically guaranteed to emit at most one row, using known
/// CTE row bounds in `scope` when available.
#[stacksafe::stacksafe]
pub(crate) fn is_at_most_one_row_in_scope(
    plan: &LogicalPlan,
    scope: &crate::algebra::Scope,
) -> bool {
    if is_guaranteed_single_row(plan) {
        return true;
    }
    match plan {
        LogicalPlan::Values { rows, .. } => rows.len() <= 1,
        LogicalPlan::CteRef { id, .. } => scope
            .get(id)
            .is_some_and(|props| props.max_rows.is_some_and(|m| m <= 1)),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => is_at_most_one_row_in_scope(input, scope),
        LogicalPlan::Limit { fetch: Some(n), .. } => *n <= 1,
        _ => false,
    }
}

/// Returns `true` when `plan` is statically guaranteed to emit at most one row.
#[stacksafe::stacksafe]
pub(crate) fn is_at_most_one_row(plan: &LogicalPlan) -> bool {
    is_at_most_one_row_in_scope(plan, &crate::algebra::Scope::default())
}

/// Returns `true` when `plan` contains any join operator.
pub(crate) fn contains_join(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.try_visit(&mut |p| {
        if matches!(p, LogicalPlan::Join { .. }) {
            found = true;
            return Err(());
        }
        Ok(())
    });
    found
}

/// Returns `true` when `plan` is statically guaranteed to produce at least one row.
#[stacksafe::stacksafe]
pub(crate) fn is_guaranteed_non_empty(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values { rows, .. } => !rows.is_empty(),
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            ..
        } => group_exprs.is_empty() && grouping_sets.is_empty(),
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => is_guaranteed_non_empty(input),
        LogicalPlan::Limit {
            input,
            skip: 0,
            fetch,
        } => fetch.is_none_or(|n| n >= 1) && is_guaranteed_non_empty(input),
        LogicalPlan::Join {
            left,
            kind:
                goose_ir::JoinKind::Regular(
                    JoinType::Left | JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn,
                ),
            ..
        } => is_guaranteed_non_empty(left),
        _ => false,
    }
}

/// Returns `true` when `plan` contains an embedded `WithCtes` block.
pub(crate) fn contains_with_ctes(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.try_visit(&mut |p| {
        if matches!(p, LogicalPlan::WithCtes { .. }) {
            found = true;
            return Err(());
        }
        Ok(())
    });
    found
}

/// Returns `true` when an uncorrelated `IN` subquery is a single-table grouped aggregate whose
/// expressions are infallible except for potential `SUM` accumulation overflow, so bare `JOIN`
/// inputs stay unwrapped for `GroupedMembership` fusion.
pub(crate) fn is_plain_grouped_sum_in_subquery(mut plan: &LogicalPlan) -> bool {
    while let LogicalPlan::Project { input, exprs, .. } = plan {
        if exprs.iter().any(|e| !e.is_infallible()) {
            return false;
        }
        plan = input;
    }
    while let LogicalPlan::Filter { input, predicate } = plan {
        if !predicate.is_infallible() {
            return false;
        }
        plan = input;
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        aggr_exprs,
        ..
    } = plan
    else {
        return false;
    };
    if group_exprs.is_empty() || group_exprs.iter().any(|e| !e.is_infallible()) {
        return false;
    }
    let aggs_ok = aggr_exprs.iter().all(|agg| match agg {
        Expr::Aggregate {
            func: AggFunc::Sum, ..
        } => !agg.any_child(|c| !c.is_infallible()),
        _ => agg.is_infallible(),
    });
    if !aggs_ok {
        return false;
    }
    let mut src = input.as_ref();
    while let LogicalPlan::Filter { input, predicate } = src {
        if !predicate.is_infallible() {
            return false;
        }
        src = input;
    }
    matches!(
        src,
        LogicalPlan::TableScan(scan) if scan.filters.iter().all(Expr::is_infallible)
    )
}

#[stacksafe::stacksafe]
pub fn reserve_cte_ids(plan: &LogicalPlan, ids: &mut HashSet<u64>) {
    match plan {
        LogicalPlan::WithCtes { ctes, .. } => ids.extend(ctes.iter().map(|cte| cte.id)),
        LogicalPlan::CteRef { id, .. } => {
            ids.insert(*id);
        }
        _ => {}
    }
    plan.visit_direct_subqueries(&mut |sub| reserve_cte_ids(sub, ids));
    for child in plan.children() {
        reserve_cte_ids(child, ids);
    }
}

// A narrow decimal SUM can fit even at the maximum row count. Keep the
// proven bound for arithmetic on the result when evaluating post-aggregate expressions.
fn sum_bound(expr: &Expr, max_rows: u64) -> Option<goose_ir::properties::NumericBound> {
    let Expr::Aggregate {
        func: AggFunc::Sum,
        args,
        data_type,
        ..
    } = expr
    else {
        return None;
    };
    goose_ir::properties::sum_bound(&args.first()?.get_type(), data_type, max_rows)
}

/// Returns a statically proven finite upper bound on the number of rows produced by
/// `plan` when the subtree is backed by literal `Values` relations. Unknown-cardinality
/// scans (`TableScan`, `CteRef`, joins over unknown inputs) return `None`.
#[stacksafe::stacksafe]
fn static_row_upper_bound(plan: &LogicalPlan) -> Option<u64> {
    match plan {
        LogicalPlan::Values { rows, .. } => Some(rows.len() as u64),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. } => static_row_upper_bound(input),
        LogicalPlan::Limit { input, fetch, .. } => {
            let base = static_row_upper_bound(input)?;
            Some(fetch.map_or(base, |f| base.min(f as u64)))
        }
        LogicalPlan::Union { inputs, .. } => inputs.iter().try_fold(0u64, |acc, child| {
            acc.checked_add(static_row_upper_bound(child)?)
        }),
        LogicalPlan::Aggregate {
            input, group_exprs, ..
        } => {
            if group_exprs.is_empty() {
                Some(1)
            } else {
                static_row_upper_bound(input)
            }
        }
        _ => None,
    }
}

/// Resolves an expression over a `Values`-backed unary chain to its exact literal values.
#[stacksafe::stacksafe]
fn resolve_values_literals(plan: &LogicalPlan, expr: &Expr) -> Option<Vec<ScalarValue>> {
    match plan {
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => resolve_values_literals(input, expr),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
                resolve_values_literals(input, exprs.get(slot)?)
            }
            Expr::Literal(val) => Some(vec![val.clone(); static_row_upper_bound(input)? as usize]),
            Expr::Cast {
                expr: inner,
                data_type,
            } => resolve_values_literals(input, inner)?
                .into_iter()
                .map(|v| v.cast_to(data_type).ok())
                .collect(),
            _ => None,
        },
        LogicalPlan::Values { schema, rows } => match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => {
                let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
                rows.iter().map(|row| row.get(slot).cloned()).collect()
            }
            Expr::Literal(val) => Some(vec![val.clone(); rows.len()]),
            Expr::Cast {
                expr: inner,
                data_type,
            } => resolve_values_literals(plan, inner)?
                .into_iter()
                .map(|v| v.cast_to(data_type).ok())
                .collect(),
            _ => None,
        },
        _ => None,
    }
}

fn literal_values_sum_may_overflow(values: &[ScalarValue], output_type: &DataType) -> bool {
    match output_type {
        DataType::Float64 => false,
        DataType::Int64 => {
            let (mut pos, mut neg) = (0_i128, 0_i128);
            for v in values {
                let n = match v {
                    ScalarValue::Null(_) => continue,
                    ScalarValue::Int8(x) => i128::from(*x),
                    ScalarValue::Int16(x) => i128::from(*x),
                    ScalarValue::Int32(x) => i128::from(*x),
                    ScalarValue::Int64(x) => i128::from(*x),
                    _ => return true,
                };
                if n > 0 {
                    pos = pos.saturating_add(n);
                } else {
                    neg = neg.saturating_add(n);
                }
            }
            pos > i128::from(i64::MAX) || neg < i128::from(i64::MIN)
        }
        DataType::UInt64 => {
            let mut pos = 0_u128;
            for v in values {
                let n = match v {
                    ScalarValue::Null(_) => continue,
                    ScalarValue::UInt8(x) => u128::from(*x),
                    ScalarValue::UInt16(x) => u128::from(*x),
                    ScalarValue::UInt32(x) => u128::from(*x),
                    ScalarValue::UInt64(x) => u128::from(*x),
                    _ => return true,
                };
                pos = pos.saturating_add(n);
            }
            pos > u128::from(u64::MAX)
        }
        DataType::Decimal(out_p, out_s) => {
            let Some(max_mag) = 10_i128.checked_pow(u32::from(*out_p)).map(|v| v - 1) else {
                return true;
            };
            let (mut pos, mut neg) = (0_i128, 0_i128);
            for v in values {
                let n = match v {
                    ScalarValue::Null(_) => continue,
                    ScalarValue::Decimal128(x, _, s) if s == out_s => *x,
                    _ => return true,
                };
                if n > 0 {
                    pos = pos.saturating_add(n);
                } else {
                    neg = neg.saturating_add(n);
                }
            }
            pos > max_mag || neg < -max_mag
        }
        _ => true,
    }
}

/// Returns `true` whenever a `SUM` aggregate output type can overflow (`!= Float64`) and
/// `goose_ir::properties::sum_bound` (together with literal `Values` accumulation when
/// available) cannot statically prove the sum fits—including unknown-cardinality inputs
/// such as `TableScan` (`static_row_upper_bound == None`).
fn sum_may_overflow_statically(agg: &Expr, input: &LogicalPlan, input_schema: &Schema) -> bool {
    let Expr::Aggregate {
        func: AggFunc::Sum,
        args,
        data_type,
        ..
    } = agg
    else {
        return false;
    };
    if *data_type == DataType::Float64 {
        return false;
    }
    let max_rows = static_row_upper_bound(input).unwrap_or(u64::MAX);
    if max_rows <= 1 {
        return false;
    }
    let Some(arg) = args.first() else {
        return false;
    };
    let arg_ty = arg
        .data_type(input_schema)
        .unwrap_or_else(|_| arg.get_type());
    if goose_ir::properties::sum_bound(&arg_ty, data_type, max_rows).is_some() {
        return false;
    }
    match resolve_values_literals(input, arg) {
        Some(values) => literal_values_sum_may_overflow(&values, data_type),
        None => true,
    }
}

/// Extra bindings can fail while reading rows, finalizing a statically overflow-prone
/// aggregate (e.g. a `Values` literal `SUM` exceeding `i64::MAX`), or evaluating fallible
/// expressions on the finished groups (e.g. `10 / SUM(v)` or narrowing `CAST`).
#[stacksafe::stacksafe]
fn has_any_correlation_key(plan: &LogicalPlan) -> bool {
    let predicate_has_key = |predicate: &Expr| {
        let factored = crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
            .map(|t| t.data)
            .unwrap_or_else(|_| predicate.clone());
        split_conjunction(factored)
            .iter()
            .any(|c| correlation_key(c).is_some())
    };
    let direct = match plan {
        LogicalPlan::Filter { predicate, .. } => predicate_has_key(predicate),
        LogicalPlan::Join {
            condition: Some(cond),
            ..
        } => predicate_has_key(cond),
        _ => false,
    };
    direct || plan.children().into_iter().any(has_any_correlation_key)
}

fn requires_guarded_domain(plan: &LogicalPlan) -> bool {
    // Only skip guarding correlated non-equi Filter conjuncts when the subquery has no
    // equi-correlation keys anywhere, so `split_correlation_predicates_in` cannot reorder an
    // equi-key across a fallible correlated predicate.
    let under_key_consumer = has_any_correlation_key(plan);
    requires_guarded_domain_inner(plan, under_key_consumer)
}

#[stacksafe::stacksafe]
fn requires_guarded_domain_inner(plan: &LogicalPlan, under_key_consumer: bool) -> bool {
    let child_consumes_keys = under_key_consumer
        || matches!(
            plan,
            LogicalPlan::Aggregate { .. } | LogicalPlan::Limit { .. } | LogicalPlan::Window { .. }
        );
    let children = plan.children();
    if children
        .iter()
        .any(|child| requires_guarded_domain_inner(child, child_consumes_keys))
    {
        return true;
    }
    let schema = match children.as_slice() {
        [one] => one.schema_ref(),
        [left, right] => std::borrow::Cow::Owned(left.schema_ref().merge(&right.schema_ref())),
        _ => plan.schema_ref(),
    };
    let column_bound = |slot: usize| {
        let [
            LogicalPlan::Aggregate {
                input, aggr_exprs, ..
            },
        ] = children.as_slice()
        else {
            return None;
        };
        let index = slot.checked_sub(schema.len() - aggr_exprs.len())?;
        let max_rows = static_row_upper_bound(input).unwrap_or(u64::MAX);
        sum_bound(aggr_exprs.get(index)?, max_rows)
    };
    let fallible = |e: &Expr| {
        let folded = crate::rules::constant_folding::fold_expr(e.clone(), &schema);
        let expr = folded.as_ref().map_or(e, |folded| &folded.data);
        !expr.is_infallible_with(
            Some(&schema),
            true,
            &goose_function::scalar_is_total,
            Some((true, Some(&column_bound))),
        )
    };
    match plan {
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().any(fallible)
                || aggr_exprs.iter().any(|agg| match agg {
                    Expr::Aggregate {
                        func: AggFunc::Avg, ..
                    } => agg.any_child(fallible),
                    Expr::Aggregate {
                        func: AggFunc::Sum, ..
                    } if !has_parent_reference(input)
                        || !sum_may_overflow_statically(agg, input, &schema) =>
                    {
                        agg.any_child(fallible)
                    }
                    _ => fallible(agg),
                })
        }
        LogicalPlan::Filter { predicate, .. } => {
            if under_key_consumer {
                fallible(predicate)
            } else {
                let factored =
                    crate::rules::predicate_pushdown::factor_common_conjuncts(predicate.clone())
                        .map(|t| t.data)
                        .unwrap_or_else(|_| predicate.clone());
                split_conjunction(factored)
                    .into_iter()
                    .any(|conjunct| !has_outer(&conjunct) && fallible(&conjunct))
            }
        }
        LogicalPlan::Project { exprs, .. } => exprs.iter().any(fallible),
        LogicalPlan::Join {
            kind, condition, ..
        } => {
            kind.schema_join_type() == JoinType::Single
                || condition.as_ref().is_some_and(fallible)
                || kind
                    .as_mark_in()
                    .is_some_and(|s| fallible(&s.left_expr) || fallible(&s.right_expr))
                || kind
                    .as_asof()
                    .is_some_and(|s| fallible(&s.left_time) || fallible(&s.right_time))
        }
        LogicalPlan::Sort { exprs, .. } => exprs.iter().any(|key| fallible(&key.expr)),
        LogicalPlan::TableScan(spec) => spec.filters.iter().any(fallible),
        LogicalPlan::Window { window_exprs, .. } => window_exprs
            .iter()
            .flat_map(|w| w.expressions())
            .any(fallible),
        other => other.any_direct_expr(&mut |e| fallible(e)),
    }
}

#[stacksafe::stacksafe]
fn needs_domain(plan: &LogicalPlan, per_binding: bool) -> bool {
    let per_binding = per_binding
        || matches!(
            plan,
            LogicalPlan::Aggregate { .. } | LogicalPlan::Limit { .. }
        );
    if per_binding {
        let needs = |predicate: &Expr| {
            goose_ir::split_conjunction_ref(predicate)
                .into_iter()
                .any(|p| has_outer(p) && correlation_key(p).is_none())
        };
        match plan {
            LogicalPlan::Filter { predicate, .. } if needs(predicate) => return true,
            LogicalPlan::Join {
                kind, condition, ..
            } if condition.as_ref().is_some_and(needs)
                || kind.as_mark_in().is_some_and(|s| {
                    (has_outer(&s.left_expr) || has_outer(&s.right_expr))
                        && correlation_key(&s.left_expr.clone().eq(s.right_expr.clone())).is_none()
                }) =>
            {
                return true;
            }
            _ => {}
        }
    }
    plan.children()
        .into_iter()
        .any(|p| needs_domain(p, per_binding))
}

impl Rewrite {
    pub(crate) fn alloc_cte_id(&mut self) -> u64 {
        let mut id = self.cte_ids.len() as u64;
        while !self.cte_ids.insert(id) {
            id += 1;
        }
        id
    }

    pub(crate) fn share_outer(&mut self, outer: &mut LogicalPlan) {
        if let LogicalPlan::CteRef { id, .. } = outer
            && self
                .lifted_ctes
                .iter()
                .any(|cte| cte.id == *id && cte.materialized)
        {
            return;
        }
        // Both consumers read the same outer rows, including any non-deterministic outputs.
        let id = self.alloc_cte_id();
        let schema = outer.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id,
            plan: outer.take(),
        });
        *outer = LogicalPlan::CteRef { id, schema };
    }

    pub(crate) fn pull_for_outer(
        &mut self,
        outer: &mut LogicalPlan,
        inner: LogicalPlan,
        guard: Option<&Expr>,
        outputs: Option<Vec<&Expr>>,
    ) -> Result<Pulled, IrError> {
        if DependentJoin::required(&inner, false) {
            self.share_outer(outer);
            let source = wrap_filter(outer.clone(), guard.cloned().into_iter().collect());
            return DependentJoin::new(source, &inner, self)?.eliminate(inner, self);
        }
        let fallible = requires_guarded_domain(&inner);
        if guard.is_none() && !fallible && !needs_domain(&inner, false) {
            return self.pull(inner, outputs);
        }
        self.share_outer(outer);
        let previous = self.domain_source.replace(wrap_filter(
            outer.clone(),
            guard.cloned().into_iter().collect(),
        ));
        let was_guarded = std::mem::replace(&mut self.guarded_domain, guard.is_some() || fallible);
        let result = self.pull(inner, outputs);
        self.guarded_domain = was_guarded;
        self.domain_source = previous;
        result
    }

    /// Returns `true` when an uncorrelated subquery of `kind` is infallible and cannot raise a
    /// scalar-subquery cardinality error, so it may be lifted without a domain gate.
    pub(crate) fn uncorrelated_subquery_is_safe(
        &mut self,
        inner: &LogicalPlan,
        kind: Kind,
    ) -> bool {
        let cardinality_safe =
            kind != Kind::Scalar || is_at_most_one_row_in_scope(inner, &self.safe_ctes);
        cardinality_safe && plan_is_infallible_subquery_mut(inner, &mut self.safe_ctes)
    }

    /// Optimistically gates an infallible uncorrelated scalar subquery whose only possible error
    /// is `MaxOneRow` cardinality (`COUNT(*) > 1`), without materializing `left` into a CTE so
    /// join reordering, eager partial aggregation, and exact runtime filter pushdown remain intact.
    ///
    /// When `|S| <= 1` (the common case), the `cnt > 1` branch has an empty build side so
    /// `EmptyBuildShortCircuit` skips `active_outer` completely with zero extra fact scans. When
    /// `|S| == 2`, the error branch probes at most one row of `active_outer` to raise the
    /// cardinality error iff an active outer row exists.
    pub(crate) fn build_optimistic_scalar_gate(
        &mut self,
        left: &LogicalPlan,
        right: LogicalPlan,
        guard: Option<&Expr>,
    ) -> (LogicalPlan, Field) {
        let right_field = right.schema().field(0).clone();
        let s_id = self.alloc_cte_id();
        let s_plan = LogicalPlan::Limit {
            input: Box::new(right),
            skip: 0,
            fetch: Some(2),
        };
        let s_schema = s_plan.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id: s_id,
            plan: s_plan,
        });
        let s_ref = LogicalPlan::CteRef {
            id: s_id,
            schema: s_schema,
        };

        let cnt_field = Field::new(self.fresh(), DataType::Int64, false).with_id(next_column_id());
        let c_id = self.alloc_cte_id();
        let c_plan = LogicalPlan::Aggregate {
            input: Box::new(s_ref.clone()),
            group_exprs: Vec::new(),
            aggr_exprs: vec![goose_ir::count_star()],
            grouping_sets: Vec::new(),
            default_groups: Vec::new(),
            schema: Schema::new(vec![cnt_field.clone()]),
        };
        let c_schema = c_plan.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id: c_id,
            plan: c_plan,
        });
        let c_ref = LogicalPlan::CteRef {
            id: c_id,
            schema: c_schema,
        };

        let ok_flag = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let ok_gate = LogicalPlan::Project {
            input: Box::new(wrap_filter(
                c_ref.clone(),
                vec![binary(col_ref(&cnt_field), BinaryOp::LtEq, lit(1_i64))],
            )),
            exprs: vec![lit(true)],
            schema: Schema::new(vec![ok_flag]),
        };

        let over = wrap_filter(
            c_ref,
            vec![binary(col_ref(&cnt_field), BinaryOp::Gt, lit(1_i64))],
        );
        let active_outer = match guard {
            Some(mask) => wrap_filter(left.clone(), vec![mask.clone()]),
            None => left.clone(),
        };
        let outer_schema = active_outer.schema();
        let err_flag = Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let err_gate = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(LogicalPlan::Join {
                    left: Box::new(active_outer),
                    right: Box::new(over),
                    kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                    condition: None,
                    schema: outer_schema,
                }),
                exprs: vec![lit(true)],
                schema: Schema::new(vec![err_flag]),
            }),
            skip: 0,
            fetch: Some(1),
        };

        let union_flag =
            Field::new(self.fresh(), DataType::Boolean, false).with_id(next_column_id());
        let gate = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Union {
                inputs: vec![ok_gate, err_gate],
                schema: Schema::new(vec![union_flag.clone()]),
            }),
            skip: 0,
            fetch: Some(1),
        };

        let out_field = right_field.with_nullable(true);
        let single = LogicalPlan::Join {
            left: Box::new(gate),
            right: Box::new(s_ref),
            kind: goose_ir::JoinKind::Regular(JoinType::Single),
            condition: None,
            schema: Schema::new(vec![union_flag, out_field.clone()]),
        };
        let gated_scalar = LogicalPlan::Project {
            input: Box::new(single),
            exprs: vec![col_ref(&out_field)],
            schema: Schema::new(vec![out_field.clone()]),
        };
        (gated_scalar, out_field)
    }

    /// Builds the 0-column, at-most-1-row Domain Gate:
    /// `Limit(1, Project([], Filter(guard, outer)))` (or `Limit(1, Project([], outer))`).
    ///
    /// Emits 1 empty row when at least one active outer row satisfies `guard` (or `outer` is
    /// non-empty), and 0 rows otherwise.
    pub(crate) fn build_domain_gate(
        &mut self,
        outer: &mut LogicalPlan,
        guard: Option<&Expr>,
    ) -> LogicalPlan {
        if !outer.any_expr(&mut has_outer) {
            self.share_outer(outer);
        }
        let active = match guard {
            Some(mask) => wrap_filter(outer.clone(), vec![mask.clone()]),
            None => outer.clone(),
        };
        LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(active),
                exprs: Vec::new(),
                schema: Schema::empty(),
            }),
            skip: 0,
            fetch: Some(1),
        }
    }

    /// Gates an uncorrelated multi-row subquery plan (`IN`, quantified comparison, or volatile
    /// shared source) by a 0-column 1-row Domain Gate via keyless `LeftSemi(_, gate)`.
    ///
    /// When `gate` produces 0 rows, execution short-circuits before evaluating `inner`; when
    /// `gate` produces 1 row, `inner` runs normally and keeps its own empty-join short-circuiting.
    pub(crate) fn gate_plan_with_domain(
        &mut self,
        inner: LogicalPlan,
        mut gate: LogicalPlan,
    ) -> LogicalPlan {
        let semi = |node: LogicalPlan, g: LogicalPlan| {
            let schema = node.schema();
            LogicalPlan::Join {
                left: Box::new(node),
                right: Box::new(g),
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                condition: None,
                schema,
            }
        };
        let mut has_internal_join = false;
        let _ = inner.try_visit(&mut |p| {
            if matches!(p, LogicalPlan::Join { .. }) {
                has_internal_join = true;
                return Err(());
            }
            Ok(())
        });
        if !has_internal_join {
            return semi(inner, gate);
        }
        if !gate.any_expr(&mut has_outer) {
            self.share_outer(&mut gate);
        }
        let gated = transform_plan_up_infallible(inner, &mut |node| {
            if matches!(
                node,
                LogicalPlan::TableScan(_)
                    | LogicalPlan::CteRef { .. }
                    | LogicalPlan::Values { .. }
                    | LogicalPlan::Aggregate { .. }
                    | LogicalPlan::Window { .. }
                    | LogicalPlan::Unnest { .. }
            ) {
                return Transformed::yes(semi(node, gate.clone()));
            }
            Transformed::no(node)
        })
        .data;
        semi(gated, gate)
    }

    pub(crate) fn ensure_binding_keys(&mut self, pulled: &mut Pulled) -> Result<(), IrError> {
        if pulled
            .predicates
            .iter()
            .all(|p| correlation_key(p).is_some())
        {
            return Ok(());
        }
        self.join_binding_domain(pulled).map(|_| ())
    }

    pub(crate) fn join_binding_domain(&mut self, pulled: &mut Pulled) -> Result<Expr, IrError> {
        let source = self.domain_source.clone().ok_or_else(|| {
            IrError::invalid_sql("Missing binding domain for non-equality correlation")
        })?;
        let schema = source.schema();
        let outer_slot = |e: &Expr| {
            let Expr::OuterColumn {
                id,
                qualifier,
                name,
                depth: 1,
                ..
            } = e
            else {
                return None;
            };
            schema.resolve_column(*id, qualifier.as_deref(), name)
        };
        let mut bindings = Vec::new();
        for predicate in &pulled.predicates {
            predicate.any_expr(&mut |e| {
                if matches!(e, Expr::OuterColumn { .. }) {
                    bindings.push(e.clone());
                }
                false
            });
        }
        let mut fields = Vec::new();
        let mut exprs = Vec::new();
        let mut replacements = HashMap::new();
        let mut keys = Vec::new();
        for binding in bindings {
            if !matches!(binding, Expr::OuterColumn { depth: 1, .. }) {
                return Err(IrError::invalid_sql(
                    "Multiple lexical depths in correlated binding domain",
                ));
            }
            let index = outer_slot(&binding)
                .ok_or_else(|| IrError::invalid_plan("Unresolved correlated binding"))?;
            if replacements.contains_key(&index) {
                continue;
            }
            let alias = self.fresh();
            let expr = crate::support::bindings::resolved_col_ref(&schema, index)
                .ok_or_else(|| IrError::invalid_plan("Ambiguous correlated binding"))?;
            let field = expr
                .to_named_field(&schema, &alias)?
                .with_id(next_column_id());
            let reference = col_ref(&field);
            replacements.insert(index, reference.clone());
            keys.push(binary(binding, BinaryOp::IsNotDistinctFrom, reference));
            exprs.push(expr);
            fields.push(field);
        }
        let domain_schema = Schema::new(fields);
        let domain = LogicalPlan::distinct(LogicalPlan::Project {
            input: Box::new(source),
            exprs,
            schema: domain_schema.clone(),
        });
        let merged = pulled.plan.schema().merge(&domain_schema);
        let predicates = std::mem::replace(&mut pulled.predicates, keys)
            .into_iter()
            .map(|p| {
                Ok(transform_expr_up(p, &mut |e| {
                    Ok(match outer_slot(&e).and_then(|i| replacements.get(&i)) {
                        Some(slot) => Transformed::yes(slot.clone()),
                        None => Transformed::no(e),
                    })
                })?
                .data)
            })
            .collect::<Result<Vec<_>, IrError>>()?;
        let matches = combine_conjunction(predicates)
            .ok_or_else(|| IrError::invalid_plan("Missing correlation predicate"))?;
        pulled.plan = LogicalPlan::Join {
            left: Box::new(pulled.plan.take()),
            right: Box::new(domain),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(matches.clone()),
            schema: merged,
        };
        Ok(matches)
    }
}
