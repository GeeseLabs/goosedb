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

//! Empty-side short-circuit predicates and 3VL permission CTE guard detection for joins.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::JoinType;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::decompose::plan_props::plan_is_volatile_or_oneshot;
use crate::engine::pipeline::decompose::plan_props::plan_may_error;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::error::ExecError;
use crate::planner::PhysicalPlan;

/// Side of a join whose emptiness is tested to decide whether the opposite (potentially
/// fallible) side can be skipped without evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinEmptySide {
    Left,
    Right,
}

/// Whether a join with 0 left (probe) rows is guaranteed to produce 0 output rows.
#[inline]
pub(crate) fn empty_left_means_empty_output(join_type: JoinType) -> bool {
    !matches!(
        join_type,
        JoinType::Right | JoinType::Full | JoinType::RightSemi
    )
}

/// Whether a join with 0 right (build) rows is guaranteed to produce 0 output rows.
#[inline]
pub(crate) fn empty_right_means_empty_output(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Cross
            | JoinType::LeftSemi
            | JoinType::Right
            | JoinType::RightSemi
    )
}

/// End of the run of spine nodes starting at `from` that all produce 0 rows when the first one
/// receives 0 rows.
pub(crate) fn empty_run_end(
    rev_nodes: &[&PhysicalPlan],
    rev_set_ops: &[Option<Box<crate::engine::set_op_dedup::SetOpDedup>>],
    from: usize,
) -> usize {
    let run = rev_nodes[from..].iter().zip(&rev_set_ops[from..]);
    from + run
        .take_while(|(node, fused)| {
            fused.is_some()
                || match node {
                    PhysicalPlan::HashJoin { join_type, .. } => {
                        empty_left_means_empty_output(*join_type)
                    }
                    PhysicalPlan::Filter { .. }
                    | PhysicalPlan::Project { .. }
                    | PhysicalPlan::Limit { .. }
                    | PhysicalPlan::Unnest { .. }
                    | PhysicalPlan::Expand { .. }
                    | PhysicalPlan::Window { .. } => true,
                    _ => false,
                }
        })
        .count()
}

/// Left input whose emptiness must be checked before the node's fallible right input may run.
pub(crate) fn left_input_guarding_fallible_right<'a>(
    node: &'a PhysicalPlan,
    ctes: Option<&crate::engine::CteResults>,
) -> Option<&'a PhysicalPlan> {
    let (left, right, join_type) = match node {
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } => (left.as_ref(), right.as_ref(), *join_type),
        PhysicalPlan::Filter { .. } => {
            let spec = crate::engine::subquery_join::NotInSpec::new(node)?;
            (spec.left, spec.right, JoinType::LeftMark)
        }
        _ => return None,
    };
    join_empty_side_needs_error_guard_with_ctes(join_type, JoinEmptySide::Left, right, ctes)
        .then_some(left)
}

/// Returns `true` when `built` is empty for `node` and that empty right side must short-circuit
/// `left` (either because `left` is fallible without a 3VL permission CTE, or because `node` is a
/// keyless join over a pure infallible `left`).
pub(crate) fn empty_build_short_circuits_left(
    node: &PhysicalPlan,
    built: Option<&BuiltJoin>,
    ctes: Option<&crate::engine::CteResults>,
) -> bool {
    let PhysicalPlan::HashJoin {
        left,
        join_type,
        on,
        filter,
        ..
    } = node
    else {
        return false;
    };
    let keyless_infallible_skip = on.is_empty()
        && filter.is_none()
        && empty_right_means_empty_output(*join_type)
        && !plan_may_error_with_ctes(left, ctes)
        && !plan_is_volatile_or_oneshot(left);
    if !keyless_infallible_skip
        && !join_empty_side_needs_error_guard_with_ctes(
            *join_type,
            JoinEmptySide::Right,
            left,
            ctes,
        )
    {
        return false;
    }
    match built {
        Some(BuiltJoin::Full { table, .. }) => table.is_build_empty(),
        Some(BuiltJoin::ElidedExactRf { rf, .. }) => {
            matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty)
        }
        _ => false,
    }
}

/// Centralized SSOT predicate: returns `true` when an empty `empty_side` guarantees 0 output
/// rows, `skipped_plan` may raise an execution error, AND `skipped_plan` does not carry an
/// optimizer-attached 3VL permission `CteRef` guard (which decides `EMPTY/FALSE` vs `UNKNOWN`
/// semantics). A `JoinReductions`-hoisted `Single(one_row, sub)` has no permission guard on its
/// left input and must still short-circuit even if `sub` references a user or outer CTE.
/// Infallible opposite sides keep normal execution to preserve profile trees.
#[inline]
pub(crate) fn join_empty_side_needs_error_guard(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
) -> bool {
    join_empty_side_needs_error_guard_with_ctes(join_type, empty_side, skipped_plan, None)
}

pub(crate) enum ResolvedCteGuard {
    Plan(Arc<PhysicalPlan>),
    Known(bool),
}

#[inline]
pub(crate) fn join_empty_side_needs_error_guard_for_fallible_with<F, M>(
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

#[inline]
pub(crate) fn join_empty_side_needs_error_guard_with_ctes(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    ctes: Option<&crate::engine::CteResults>,
) -> bool {
    let resolve_cte = |id: u64| {
        let def = ctes.and_then(|c| c.defs.lock().get(&id).cloned());
        def.map(ResolvedCteGuard::Plan)
    };
    let may_error_fn = |p: &PhysicalPlan| plan_may_error_with_ctes(p, ctes);
    join_empty_side_needs_error_guard_for_fallible_with(
        join_type,
        empty_side,
        skipped_plan,
        may_error_fn(skipped_plan),
        &resolve_cte,
        &may_error_fn,
    )
}

pub(crate) fn plan_may_error_with_ctes(
    plan: &PhysicalPlan,
    ctes: Option<&crate::engine::CteResults>,
) -> bool {
    fn check(
        plan: &PhysicalPlan,
        ctes: Option<&crate::engine::CteResults>,
        visited: &mut HashSet<u64>,
    ) -> bool {
        if plan_may_error(plan) {
            return true;
        }
        let Some(ctes) = ctes else {
            return false;
        };
        let mut found = false;
        plan.visit(&mut |node| {
            if found {
                return;
            }
            if let PhysicalPlan::CteRef { id, .. } = node
                && visited.insert(*id)
            {
                let def = ctes.defs.lock().get(id).cloned();
                if let Some(def) = def
                    && check(&def, Some(ctes), visited)
                {
                    found = true;
                }
            }
        });
        found
    }
    check(plan, ctes, &mut HashSet::new())
}

/// Returns `true` when `plan` (peeling transparent `Project`/`Limit`/`Exchange` wrappers) is a
/// `JoinReductions`-hoisted scalar join `Single(one_row, sub)`. Unlike a 3VL permission-guarded
/// `Single(CteRef(perm), ...)`, its left input is a literal one-row source with no independent
/// permission semantics, so an empty opposite join side must always short-circuit it.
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
/// `CteRef` defined outside `plan` (either on the left input of a `JoinType::Single`, on the
/// right/left input of a keyless `LeftSemi`/`RightSemi`, or as a direct `__subquery_*` Boolean
/// guard on a keyless `Cross`/`Inner` join).
///
/// Ordinary user `WITH ... AS MATERIALIZED` CTEs and local `WithCtes` blocks nested inside
/// `plan` return `false`, so an empty outer join side still short-circuits them cleanly.
pub(crate) fn plan_has_external_permission_cte_guard_with<F, M>(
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
            // Form 1: top-level keyless `Single(P, sub)` permission-guarded scalar subquery
            // emitted by `guard_tree`, carrying explicit `PERMISSION_CTE_ID_BIT` provenance.
            if *join_type == JoinType::Single
                && on.is_empty()
                && filter.is_none()
                && !plan_may_error(left)
                && plan_has_external_permission_cte_ref(left, local_ctes)
            {
                return true;
            }
            // Form 2: top-level keyless `LeftSemi(sub, P)` (or planner-flipped `RightSemi(P, sub)`)
            // permission-guarded leaf/subquery emitted by `guard_tree`.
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
            // Form 2b: `guard_evaluation_with_permission` wraps fallible filters inside `EXISTS` /
            // `NOT EXISTS` / `IN` with keyless `Cross(input, CteRef(P))` (which `FilterIntoJoin`
            // may fold into keyless `Inner { on: [], filter: Some(...) }`), where `P` carries
            // explicit `PERMISSION_CTE_ID_BIT` provenance.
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
            // Form 3:
            // - Only when the enclosing join is `Inner | Cross` (`allow_infallible_sibling`) and
            //   this join is an infallible `Inner | Cross | Semi | Anti` join (e.g. `join_reorder`
            //   placed an infallible base table beside a permission-guarded `Single(P, sub)` or
            //   pushed a permission-guarded `IN`/`EXISTS` `LeftSemi`/`LeftAnti` onto an infallible
            //   table within the same outer `WHERE` conjunction) may an infallible sibling skip the
            //   permission check.
            // - For every other join (including `LeftMark`/`Single` or a join with fallible
            //   predicates, or when nested under an outer semi/anti join), BOTH sides must be
            //   permission-guarded so nested 2-table `IN` / `EXISTS` subqueries remain
            //   short-circuited by an empty outer input.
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

/// Centralized SSOT short-circuit decision for stream-based join entrypoints.
pub(crate) fn should_short_circuit_empty_join_side(
    join_type: JoinType,
    empty_side: JoinEmptySide,
    skipped_plan: &PhysicalPlan,
    checked_stream: &mut crate::spill_buffer::BatchStream,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<bool, ExecError> {
    if !join_empty_side_needs_error_guard_with_ctes(
        join_type,
        empty_side,
        skipped_plan,
        ctx.cte_results,
    ) {
        return Ok(false);
    }
    Ok(!checked_stream.has_any_rows(&|| ctx.check_cancelled())?)
}
