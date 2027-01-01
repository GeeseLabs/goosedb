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

//! Runtime empty-side short-circuit adapters bridging [`crate::planner::guards`] to live
//! CTE results, built join tables, and batch streams.

use std::collections::HashSet;

use goose_ir::JoinType;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::error::ExecError;
use crate::planner::PhysicalPlan;
use crate::planner::guards::JoinEmptySide;
use crate::planner::guards::ResolvedCteGuard;
use crate::planner::guards::empty_left_means_empty_output;
use crate::planner::guards::empty_right_means_empty_output;
use crate::planner::guards::join_empty_side_needs_error_guard_for_fallible_with;
use crate::planner::guards::plan_is_volatile_or_oneshot;
use crate::planner::guards::plan_may_error;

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
/// `left`.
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
