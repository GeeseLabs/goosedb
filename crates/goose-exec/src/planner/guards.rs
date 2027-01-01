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

//! Static emptiness, volatility/one-shot, fallibility, and 3VL permission-guard predicates
//! over [`PhysicalPlan`], shared by physical pipeline execution and distributed stage DAG
//! compilation.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::JoinType;

use crate::planner::PhysicalPlan;
use crate::planner::cardinality::Catalog;

/// Side of a join whose emptiness is tested to decide whether the opposite (potentially
/// fallible) side can be skipped without evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinEmptySide {
    Left,
    Right,
}

/// Resolution result for an outer CTE definition inspected during 3VL permission-guard analysis.
pub enum ResolvedCteGuard {
    Plan(Arc<PhysicalPlan>),
    Known(bool),
}

/// Whether a join with 0 left (probe) rows is guaranteed to produce 0 output rows.
#[inline]
pub fn empty_left_means_empty_output(join_type: JoinType) -> bool {
    !matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

/// Whether a join with 0 right (build) rows is guaranteed to produce 0 output rows.
#[inline]
pub fn empty_right_means_empty_output(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Cross
            | JoinType::LeftSemi
            | JoinType::Right
            | JoinType::RightSemi
    )
}

pub(crate) fn plan_is_statically_empty(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            ..
        } => true,
        PhysicalPlan::Values { rows, .. } => rows.is_empty(),
        PhysicalPlan::Scan { spec } => spec.limit == Some(0),
        _ => false,
    }
}

pub(crate) fn set_op_dedup_needs_empty_probe_guard(
    plan: &PhysicalPlan,
    _catalog: &Catalog,
) -> bool {
    let PhysicalPlan::HashAgg { input, .. } = plan else {
        return false;
    };
    let PhysicalPlan::HashJoin {
        right, join_type, ..
    } = input.as_ref()
    else {
        return false;
    };
    join_empty_side_needs_error_guard(*join_type, JoinEmptySide::Left, right)
}

pub(crate) fn scan_is_statically_non_empty(plan: &PhysicalPlan, catalog: &Catalog) -> bool {
    match plan {
        PhysicalPlan::Values { rows, .. } => !rows.is_empty(),
        PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            ..
        } => true,
        PhysicalPlan::Scan { spec } => {
            spec.filters.is_empty()
                && spec.key_sets.is_empty()
                && spec.limit != Some(0)
                && catalog.get(&spec.table_name).is_some_and(|src| {
                    matches!(
                        src.estimated_row_count(),
                        Some(goose_ir::stats::Estimate::Exact { value, .. }) if value > 0
                    )
                })
        }
        _ => false,
    }
}

fn is_unfiltered_scan_side(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::Scan { spec } => {
                return spec.filters.is_empty() && spec.key_sets.is_empty() && spec.limit.is_none();
            }
            PhysicalPlan::ExchangeSource {
                has_filter_or_reduction,
                ..
            } => return !*has_filter_or_reduction,
            PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::Exchange { input, .. } => plan = input,
            _ => return false,
        }
    }
}

/// Whether an enclosing join may emit selective runtime filters onto its probe input.
pub fn enclosing_join_may_filter(node: &PhysicalPlan) -> bool {
    let PhysicalPlan::HashJoin {
        right,
        join_type,
        filter,
        ..
    } = node
    else {
        return false;
    };
    if *join_type == JoinType::Left {
        return false;
    }
    *join_type != JoinType::Inner || filter.is_some() || !is_unfiltered_scan_side(right)
}

#[stacksafe::stacksafe]
pub fn plan_is_volatile_or_oneshot(plan: &PhysicalPlan) -> bool {
    let is_non_det = |e: &goose_ir::Expr| !e.is_deterministic();
    match plan {
        PhysicalPlan::ExchangeSource { .. } => true,
        PhysicalPlan::Scan { spec } => spec.filters.iter().any(is_non_det),
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::CteRef { .. } => false,
        PhysicalPlan::Filter { input, predicate } => {
            is_non_det(predicate) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            exprs.iter().any(is_non_det) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            on,
            filter,
            ..
        } => {
            on.iter().any(|(l, r)| is_non_det(l) || is_non_det(r))
                || filter.as_ref().is_some_and(is_non_det)
                || plan_is_volatile_or_oneshot(left)
                || plan_is_volatile_or_oneshot(right)
        }
        PhysicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            on.iter().any(|(l, r)| is_non_det(l) || is_non_det(r))
                || is_non_det(left_time)
                || is_non_det(right_time)
                || plan_is_volatile_or_oneshot(left)
                || plan_is_volatile_or_oneshot(right)
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().any(is_non_det)
                || aggr_exprs.iter().any(is_non_det)
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_is_volatile_or_oneshot(input),
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            exprs.iter().any(|s| is_non_det(&s.expr)) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            projections.iter().any(|r| r.iter().any(is_non_det))
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            exprs.iter().any(is_non_det)
                || outer_on.as_ref().is_some_and(is_non_det)
                || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            window_exprs.iter().any(|w| {
                w.args.iter().any(is_non_det)
                    || w.partition_by.iter().any(is_non_det)
                    || w.order_by.iter().any(|s| is_non_det(&s.expr))
            }) || plan_is_volatile_or_oneshot(input)
        }
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(plan_is_volatile_or_oneshot),
        PhysicalPlan::WithCtes { ctes, body } => {
            ctes.iter().any(|c| plan_is_volatile_or_oneshot(&c.plan))
                || plan_is_volatile_or_oneshot(body)
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_is_volatile_or_oneshot(base) || plan_is_volatile_or_oneshot(step)
        }
    }
}

#[stacksafe::stacksafe]
pub fn plan_may_error(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { spec } => {
            let Ok(schema) = spec.filter_schema() else {
                return true;
            };
            spec.filters
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
        }
        PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::CteRef { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, predicate } => {
            let schema = input.schema();
            !goose_function::expr_is_infallible(predicate, Some(&schema)) || plan_may_error(input)
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            if *join_type == JoinType::Single {
                return true;
            }
            let ls = left.schema();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            on.iter().any(|(l, r)| {
                !goose_function::expr_is_infallible(l, Some(&ls))
                    || !goose_function::expr_is_infallible(r, Some(&rs))
            }) || filter
                .as_ref()
                .is_some_and(|expr| !goose_function::expr_is_infallible(expr, Some(&combined)))
                || plan_may_error(left)
                || plan_may_error(right)
        }
        PhysicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            let ls = left.schema();
            let rs = right.schema();
            on.iter().any(|(l, r)| {
                !goose_function::expr_is_infallible(l, Some(&ls))
                    || !goose_function::expr_is_infallible(r, Some(&rs))
            }) || !goose_function::expr_is_infallible(left_time, Some(&ls))
                || !goose_function::expr_is_infallible(right_time, Some(&rs))
                || plan_may_error(left)
                || plan_may_error(right)
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            let schema = input.schema();
            group_exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || aggr_exprs
                    .iter()
                    .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_may_error(input),
        PhysicalPlan::Sort { input, exprs } | PhysicalPlan::TopN { input, exprs, .. } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|s| !goose_function::expr_is_infallible(&s.expr, Some(&schema)))
                || plan_may_error(input)
        }
        PhysicalPlan::Expand {
            input, projections, ..
        } => {
            let schema = input.schema();
            projections.iter().any(|row| {
                row.iter()
                    .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
            }) || plan_may_error(input)
        }
        PhysicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            let schema = input.schema();
            exprs
                .iter()
                .any(|expr| !goose_function::expr_is_infallible(expr, Some(&schema)))
                || outer_on.is_some()
                || plan_may_error(input)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            let schema = input.schema();
            window_exprs.iter().any(|w| {
                w.args
                    .iter()
                    .any(|e| !goose_function::expr_is_infallible(e, Some(&schema)))
                    || w.partition_by
                        .iter()
                        .any(|e| !goose_function::expr_is_infallible(e, Some(&schema)))
                    || w.order_by
                        .iter()
                        .any(|s| !goose_function::expr_is_infallible(&s.expr, Some(&schema)))
            }) || plan_may_error(input)
        }
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(plan_may_error),
        PhysicalPlan::WithCtes { ctes, body } => {
            ctes.iter().any(|c| plan_may_error(&c.plan)) || plan_may_error(body)
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_may_error(base) || plan_may_error(step)
        }
    }
}

/// Centralized SSOT predicate: returns `true` when an empty `empty_side` guarantees 0 output
/// rows, `skipped_plan` may raise an execution error, AND `skipped_plan` does not carry an
/// optimizer-attached 3VL permission `CteRef` guard.
#[inline]
pub(crate) fn join_empty_side_needs_error_guard(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
) -> bool {
    let resolve_cte = |_: u64| None;
    let may_error_fn = |p: &PhysicalPlan| plan_may_error(p);
    join_empty_side_needs_error_guard_for_fallible_with(
        join_type,
        empty_side,
        skipped_plan,
        may_error_fn(skipped_plan),
        &resolve_cte,
        &may_error_fn,
    )
}

#[inline]
pub fn join_empty_side_needs_error_guard_for_fallible_with<F, M>(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    may_error: bool,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    let guarantees_empty = match empty_side {
        JoinEmptySide::Left => empty_left_means_empty_output(join_type),
        JoinEmptySide::Right => empty_right_means_empty_output(join_type),
    };
    let allow_infallible_sibling = matches!(join_type, JoinType::Inner | JoinType::Cross);
    guarantees_empty
        && may_error
        && (is_hoisted_one_row_single(skipped_plan)
            || !plan_has_external_permission_cte_guard_with(
                skipped_plan,
                allow_infallible_sibling,
                resolve_cte,
                plan_may_error_fn,
            ))
}

/// Returns `true` when `plan` (peeling transparent `Project`/`Limit`/`Exchange` wrappers) is a
/// `JoinReductions`-hoisted scalar join `Single(one_row, sub)`.
fn is_hoisted_one_row_single(mut plan: &PhysicalPlan) -> bool {
    fn peel_transparent(mut node: &PhysicalPlan) -> &PhysicalPlan {
        loop {
            match node {
                PhysicalPlan::Project { input, .. }
                | PhysicalPlan::Limit { input, .. }
                | PhysicalPlan::Exchange { input, .. } => node = input,
                _ => return node,
            }
        }
    }
    plan = peel_transparent(plan);
    let PhysicalPlan::HashJoin {
        join_type: JoinType::Single,
        left,
        ..
    } = plan
    else {
        return false;
    };
    matches!(
        peel_transparent(left),
        PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            ..
        }
    ) || matches!(
        peel_transparent(left),
        PhysicalPlan::Values { rows, .. } if rows.len() == 1
    )
}

/// Returns `true` when `plan` contains an optimizer-attached 3VL permission guard referencing a
/// `CteRef` defined outside `plan`.
pub fn plan_has_external_permission_cte_guard_with<F, M>(
    plan: &PhysicalPlan,
    allow_infallible_sibling: bool,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    let mut local_ctes = HashSet::new();
    let mut visited_ctes = HashSet::new();
    plan_has_external_permission_cte_guard_inner(
        plan,
        allow_infallible_sibling,
        &mut local_ctes,
        &mut visited_ctes,
        resolve_cte,
        plan_may_error_fn,
    )
}

#[stacksafe::stacksafe]
fn plan_has_external_permission_cte_ref(
    plan: &PhysicalPlan,
    local_ctes: &mut HashSet<u64>,
) -> bool {
    match plan {
        PhysicalPlan::CteRef { id, .. } => {
            !local_ctes.contains(id) && goose_ir::is_permission_cte_id(*id)
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Window { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => {
            plan_has_external_permission_cte_ref(input, local_ctes)
        }
        PhysicalPlan::HashJoin { left, right, .. } | PhysicalPlan::AsofJoin { left, right, .. } => {
            plan_has_external_permission_cte_ref(left, local_ctes)
                || plan_has_external_permission_cte_ref(right, local_ctes)
        }
        PhysicalPlan::Union { inputs, .. } => inputs
            .iter()
            .any(|input| plan_has_external_permission_cte_ref(input, local_ctes)),
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut added = Vec::with_capacity(ctes.len());
            let mut found = false;
            for cte in ctes {
                if plan_has_external_permission_cte_ref(&cte.plan, local_ctes) {
                    found = true;
                    break;
                }
                if local_ctes.insert(cte.id) {
                    added.push(cte.id);
                }
            }
            if !found {
                found = plan_has_external_permission_cte_ref(body, local_ctes);
            }
            for id in added {
                local_ctes.remove(&id);
            }
            found
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_has_external_permission_cte_ref(base, local_ctes)
                || plan_has_external_permission_cte_ref(step, local_ctes)
        }
    }
}

#[stacksafe::stacksafe]
fn plan_has_external_permission_cte_guard_inner<F, M>(
    plan: &PhysicalPlan,
    allow_infallible_sibling: bool,
    local_ctes: &mut HashSet<u64>,
    visited_ctes: &mut HashSet<u64>,
    resolve_cte: &F,
    plan_may_error_fn: &M,
) -> bool
where
    F: Fn(u64) -> Option<ResolvedCteGuard>,
    M: Fn(&PhysicalPlan) -> bool,
{
    match plan {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            if *join_type == JoinType::Single
                && on.is_empty()
                && filter.is_none()
                && !plan_may_error(left)
                && plan_has_external_permission_cte_ref(left, local_ctes)
            {
                return true;
            }
            if on.is_empty()
                && filter.is_none()
                && ((*join_type == JoinType::LeftSemi
                    && !plan_may_error(right)
                    && plan_has_external_permission_cte_ref(right, local_ctes))
                    || (*join_type == JoinType::RightSemi
                        && !plan_may_error(left)
                        && plan_has_external_permission_cte_ref(left, local_ctes)))
            {
                return true;
            }
            let is_direct_external_perm_cte = |mut node: &PhysicalPlan| {
                if plan_may_error(node) {
                    return false;
                }
                loop {
                    match node {
                        PhysicalPlan::Project { input, .. }
                        | PhysicalPlan::Limit { input, .. }
                        | PhysicalPlan::Exchange { input, .. }
                        | PhysicalPlan::OrderedProducer { input } => node = input,
                        PhysicalPlan::CteRef { id, .. } => {
                            return !local_ctes.contains(id) && goose_ir::is_permission_cte_id(*id);
                        }
                        _ => return false,
                    }
                }
            };
            if matches!(join_type, JoinType::Cross | JoinType::Inner)
                && on.is_empty()
                && (is_direct_external_perm_cte(left) || is_direct_external_perm_cte(right))
            {
                return true;
            }
            let ls = left.schema();
            let rs = right.schema();
            let combined = ls.merge(&rs);
            let join_itself_may_error = *join_type == JoinType::Single
                || on.iter().any(|(l, r)| {
                    !goose_function::expr_is_infallible(l, Some(&ls))
                        || !goose_function::expr_is_infallible(r, Some(&rs))
                })
                || filter
                    .as_ref()
                    .is_some_and(|expr| !goose_function::expr_is_infallible(expr, Some(&combined)));
            let can_exempt_infallible = allow_infallible_sibling
                && matches!(
                    join_type,
                    JoinType::Inner
                        | JoinType::Cross
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti
                        | JoinType::RightSemi
                )
                && !join_itself_may_error;
            if !can_exempt_infallible {
                plan_has_external_permission_cte_guard_inner(
                    left,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                ) && plan_has_external_permission_cte_guard_inner(
                    right,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                )
            } else {
                let left_fallible = plan_may_error_fn(left);
                let right_fallible = plan_may_error_fn(right);
                (left_fallible || right_fallible)
                    && (!left_fallible
                        || plan_has_external_permission_cte_guard_inner(
                            left,
                            true,
                            local_ctes,
                            visited_ctes,
                            resolve_cte,
                            plan_may_error_fn,
                        ))
                    && (!right_fallible
                        || plan_has_external_permission_cte_guard_inner(
                            right,
                            true,
                            local_ctes,
                            visited_ctes,
                            resolve_cte,
                            plan_may_error_fn,
                        ))
            }
        }
        PhysicalPlan::AsofJoin { left, right, .. } => {
            plan_has_external_permission_cte_guard_inner(
                left,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            ) && plan_has_external_permission_cte_guard_inner(
                right,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            )
        }
        PhysicalPlan::CteRef { id, .. } => {
            if local_ctes.contains(id) || !visited_ctes.insert(*id) {
                return false;
            }
            let result = match resolve_cte(*id) {
                Some(ResolvedCteGuard::Known(val)) => val,
                Some(ResolvedCteGuard::Plan(def)) => plan_has_external_permission_cte_guard_inner(
                    &def,
                    false,
                    local_ctes,
                    visited_ctes,
                    resolve_cte,
                    plan_may_error_fn,
                ),
                None => false,
            };
            visited_ctes.remove(id);
            result
        }
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. } => false,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::OrderedProducer { input }
        | PhysicalPlan::Sink { input, .. } => plan_has_external_permission_cte_guard_inner(
            input,
            allow_infallible_sibling,
            local_ctes,
            visited_ctes,
            resolve_cte,
            plan_may_error_fn,
        ),
        PhysicalPlan::HashAgg { input, .. }
        | PhysicalPlan::Distinct { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Window { input, .. } => plan_has_external_permission_cte_guard_inner(
            input,
            false,
            local_ctes,
            visited_ctes,
            resolve_cte,
            plan_may_error_fn,
        ),
        PhysicalPlan::Union { inputs, .. } => {
            !inputs.is_empty()
                && inputs.iter().all(|input| {
                    plan_has_external_permission_cte_guard_inner(
                        input,
                        false,
                        local_ctes,
                        visited_ctes,
                        resolve_cte,
                        plan_may_error_fn,
                    )
                })
        }
        PhysicalPlan::WithCtes { ctes, body } => {
            let mut added = Vec::with_capacity(ctes.len());
            for cte in ctes {
                if local_ctes.insert(cte.id) {
                    added.push(cte.id);
                }
            }
            let found = plan_has_external_permission_cte_guard_inner(
                body,
                allow_infallible_sibling,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            );
            for id in added {
                local_ctes.remove(&id);
            }
            found
        }
        PhysicalPlan::RecursiveUnion { base, step, .. } => {
            plan_has_external_permission_cte_guard_inner(
                base,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            ) && plan_has_external_permission_cte_guard_inner(
                step,
                false,
                local_ctes,
                visited_ctes,
                resolve_cte,
                plan_may_error_fn,
            )
        }
    }
}
