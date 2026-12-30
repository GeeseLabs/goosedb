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
use goose_ir::transform_plan_up;

use crate::rules::subquery::Pulled;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::conditional;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::dependent::DependentJoin;
use crate::rules::subquery::has_outer;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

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
        let mut id = self.cte_ids.len() as u64;
        while !self.cte_ids.insert(id) {
            id += 1;
        }
        let schema = outer.schema();
        self.lifted_ctes.push(CteDef {
            materialized: true,
            id,
            plan: outer.take(),
        });
        *outer = LogicalPlan::CteRef { id, schema };
    }

    /// Share an optimizer-synthesized 3VL permission-guard CTE with explicit
    /// [`goose_ir::PERMISSION_CTE_ID_BIT`] provenance so execution short-circuiting never relies
    /// on user-forgeable column names or structural heuristics.
    pub(crate) fn share_permission_outer(&mut self, outer: &mut LogicalPlan) {
        if let LogicalPlan::CteRef { id, .. } = outer
            && goose_ir::is_permission_cte_id(*id)
            && self
                .lifted_ctes
                .iter()
                .any(|cte| cte.id == *id && cte.materialized)
        {
            return;
        }
        let mut raw = self.cte_ids.len() as u64;
        let id = loop {
            let candidate = goose_ir::tag_permission_cte_id(raw);
            if self.cte_ids.insert(candidate) {
                break candidate;
            }
            raw += 1;
        };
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

    /// A guarded uncorrelated subquery is shared across selected outer rows.
    /// Route fallible operators through the one-row permission relation before
    /// they read their inputs. An empty permission relation supplies zero rows.
    pub(crate) fn guard_evaluation(
        &mut self,
        inner: LogicalPlan,
        outer: &mut LogicalPlan,
        guard: &Expr,
    ) -> Result<LogicalPlan, IrError> {
        if !Self::plan_needs_evaluation_guard(&inner) {
            return Ok(inner);
        }
        self.share_outer(outer);
        let active = wrap_filter(outer.clone(), vec![guard.clone()]);
        let field = guard
            .to_named_field(&active.schema(), self.fresh())?
            .with_id(next_column_id());
        let permission = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(active),
                exprs: vec![guard.clone()],
                schema: Schema::new(vec![field]),
            }),
            skip: 0,
            fetch: Some(1),
        };
        self.guard_evaluation_with_permission(inner, permission)
    }

    pub(crate) fn plan_needs_evaluation_guard(inner: &LogicalPlan) -> bool {
        #[stacksafe::stacksafe]
        fn has_cardinality_check(plan: &LogicalPlan) -> bool {
            matches!(
                plan,
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Single),
                    ..
                }
            ) || plan.children().into_iter().any(has_cardinality_check)
        }
        inner.any_expr(&mut |e| !e.is_infallible()) || has_cardinality_check(inner)
    }

    /// Whether `inner` contains an internal join (or `CteRef`) whose empty-side error
    /// short-circuiting would be suppressed if leaf/operator gates inside `inner` carried
    /// `PERMISSION_CTE_ID_BIT`.
    ///
    /// Two shapes do not need an extra untagged wrapper CTE:
    /// 1. Join-free / `CteRef`-free single-table plans (`SELECT 1 / (x - 1) FROM one_row`), where
    ///    there is no internal join between two input relations.
    /// 2. A join-free, `CteRef`-free, expression-infallible `JoinType::Single` filtered by a strict
    ///    comparison that `join_reductions::reduce` hoists into `InnerJoin(left, Single(one_row,
    ///    right))` (such as `d_date IN (SELECT d_date FROM date_dim WHERE d_week_seq = (SELECT
    ///    ...))`), because execution unconditionally short-circuits a hoisted `Single(one_row,
    ///    ...)` when `left` is empty regardless of `PERMISSION_CTE_ID_BIT`.
    fn inner_needs_untagged_permission_gate(inner: &LogicalPlan) -> bool {
        #[stacksafe::stacksafe]
        fn has_join_or_cte_ref(plan: &LogicalPlan) -> bool {
            matches!(plan, LogicalPlan::Join { .. } | LogicalPlan::CteRef { .. })
                || plan
                    .try_for_each_child(|child| {
                        if has_join_or_cte_ref(child) {
                            Err(())
                        } else {
                            Ok(())
                        }
                    })
                    .is_err()
        }

        fn is_reducible_infallible_single_join(mut plan: &LogicalPlan) -> bool {
            loop {
                match plan {
                    LogicalPlan::Project { input, exprs, .. }
                        if exprs.iter().all(Expr::is_infallible) =>
                    {
                        plan = input;
                    }
                    LogicalPlan::Limit { input, .. } => {
                        plan = input;
                    }
                    LogicalPlan::Filter { input, predicate } if predicate.is_infallible() => {
                        let Some((
                            LogicalPlan::Join {
                                left,
                                right,
                                kind: goose_ir::JoinKind::Regular(JoinType::Single),
                                ..
                            },
                            _,
                        )) = crate::support::outer::projected_join(input)
                        else {
                            return false;
                        };
                        return !has_join_or_cte_ref(left)
                            && !has_join_or_cte_ref(right)
                            && !Rewrite::plan_needs_evaluation_guard(left)
                            && !Rewrite::plan_needs_evaluation_guard(right)
                            && crate::rules::join_reductions::reduce(input, predicate).is_some();
                    }
                    _ => return false,
                }
            }
        }

        has_join_or_cte_ref(inner) && !is_reducible_infallible_single_join(inner)
    }

    pub(crate) fn guard_evaluation_with_permission(
        &mut self,
        inner: LogicalPlan,
        mut permission: LogicalPlan,
    ) -> Result<LogicalPlan, IrError> {
        if !Self::plan_needs_evaluation_guard(&inner) {
            return Ok(inner);
        }
        // Keep `PERMISSION_CTE_ID_BIT` strictly at the outer 3VL boundary of the lifted subquery
        // RHS whenever `inner` contains an internal join whose empty-side error short-circuiting
        // depends on untagged leaf/operator gates (e.g. `sub_zero JOIN fallible_u` or an
        // unhoisted `Single(sub_zero, two_rows)`).
        if matches!(&permission, LogicalPlan::CteRef { id, .. } if goose_ir::is_permission_cte_id(*id))
            && Self::inner_needs_untagged_permission_gate(&inner)
        {
            let orig = permission.schema().field(0).clone();
            let (mut gate, _) = self.project_fresh_cols(permission, std::slice::from_ref(&orig));
            self.share_outer(&mut gate);
            permission = gate;
        }
        let flag = col_ref(permission.schema().field(0));
        Ok(transform_plan_up(inner, &mut |mut node| {
            let original = node.schema();
            // Empty every leaf, including the probe of a nested scalar join.
            // This also prevents eager computation of fallible build-side join keys.
            if matches!(
                node,
                LogicalPlan::TableScan(_) | LogicalPlan::CteRef { .. } | LogicalPlan::Values { .. }
            ) {
                return Ok(Transformed::yes(LogicalPlan::Join {
                    left: Box::new(node),
                    right: Box::new(permission.clone()),
                    kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                    condition: None,
                    schema: original,
                }));
            }
            let needs_flag = matches!(node, LogicalPlan::Filter { .. });
            let input = match &mut node {
                LogicalPlan::Filter { predicate, input } if !predicate.is_infallible() => input,
                LogicalPlan::Project { exprs, input, .. }
                    if exprs.iter().any(|e| !e.is_infallible()) =>
                {
                    input
                }
                LogicalPlan::Aggregate { input, .. }
                | LogicalPlan::Window { input, .. }
                | LogicalPlan::Unnest { input, .. } => input,
                LogicalPlan::Sort { exprs, input }
                    if exprs.iter().any(|s| !s.expr.is_infallible()) =>
                {
                    input
                }
                _ => return Ok(Transformed::no(node)),
            };
            let (join_type, schema) = if needs_flag {
                (JoinType::Cross, input.schema().merge(&permission.schema()))
            } else {
                (JoinType::LeftSemi, input.schema())
            };
            **input = LogicalPlan::Join {
                left: Box::new(input.take()),
                right: Box::new(permission.clone()),
                kind: goose_ir::JoinKind::Regular(join_type),
                condition: None,
                schema,
            };
            if let LogicalPlan::Filter { predicate, .. } = &mut node {
                // Both inputs are referenced, preventing the optimizer from
                // pushing the fallible predicate below the permission check.
                *predicate = conditional(flag.clone(), predicate.take(), lit(false));
            }
            Ok(Transformed::yes(restore(node, original)))
        })?
        .data)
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
