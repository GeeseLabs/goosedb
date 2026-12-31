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

//! Static emptiness, volatility/one-shot, and fallibility predicates over [`PhysicalPlan`].

use goose_ir::JoinType;

use crate::engine::pipeline::decompose::empty_guard::JoinEmptySide;
use crate::engine::pipeline::decompose::empty_guard::join_empty_side_needs_error_guard;
use crate::planner::PhysicalPlan;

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
    _catalog: &crate::planner::cardinality::Catalog,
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

pub(crate) fn scan_is_statically_non_empty(
    plan: &PhysicalPlan,
    catalog: &crate::planner::cardinality::Catalog,
) -> bool {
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
