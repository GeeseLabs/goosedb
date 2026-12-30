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

//! Shrink highly repetitive inputs before materializing a null-safe `LeftSemi` intersection.
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction_ref;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::estimate_cardinality;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::is_positional_distinct_aggregate;

pub struct IntersectInputs;

fn is_null_safe_intersect_join(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join {
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(condition),
        ..
    } = plan
    else {
        return false;
    };
    split_conjunction_ref(condition).into_iter().all(|term| {
        matches!(
            term,
            Expr::BinaryExpr {
                op: BinaryOp::IsNotDistinctFrom,
                ..
            }
        )
    })
}

fn try_shrink_input(input: &mut LogicalPlan, stats: &dyn StatisticsProvider) -> bool {
    if matches!(
        input,
        LogicalPlan::Aggregate {
            default_groups,
            grouping_sets,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty()
    ) || matches!(input, LogicalPlan::Window { .. })
        || !input
            .schema_ref()
            .fields
            .iter()
            .all(|f| is_substitutable_eq_type(&f.data_type))
    {
        return false;
    }
    let Some(groups) = distinct_tuple_bound(input, stats) else {
        return false;
    };
    // A separate hash pass must at least halve the rows retained and
    // rehashed by the semi join. Unknown domains keep the old plan.
    // Always wrap the repetitive input with `LogicalPlan::distinct` here so
    // downstream `EagerDistinctPushdown` can push the deduplication below inner
    // dimension joins and elide redundant outer distincts on duplicate-insensitive
    // build sides.
    if estimate_cardinality(input, Some(stats)).est_rows > 2.0 * groups as f64 {
        *input = LogicalPlan::distinct(input.take());
        true
    } else {
        false
    }
}

impl OptimizerRule for IntersectInputs {
    fn name(&self) -> &'static str {
        "IntersectInputs"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::IntersectInputs)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn StatisticsProvider>,
        _memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false, Some(root_id)));
        };
        let result = goose_ir::transform_plan_up(plan, &mut |mut node| {
            // Case 1: Outer Aggregate(distinct) wrapping a desugared INTERSECT LeftSemi join.
            // If `left` is highly repetitive, deduplicate `left` below the semi join and replace
            // the now-redundant outer Aggregate(distinct) with a passthrough Project.
            if is_positional_distinct_aggregate(&node)
                && let LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    schema,
                    ..
                } = &mut node
                && is_null_safe_intersect_join(input)
            {
                let LogicalPlan::Join { left, right, .. } = input.as_mut() else {
                    unreachable!()
                };
                let right_changed = try_shrink_input(right, stats);
                let left_changed = try_shrink_input(left, stats);
                if left_changed {
                    let exprs = std::mem::take(group_exprs);
                    let out_schema = std::mem::replace(schema, goose_ir::Schema::empty());
                    return Ok(Transformed::yes(LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs,
                        schema: out_schema,
                    }));
                }
                return Ok(Transformed {
                    data: node,
                    transformed: right_changed,
                });
            }

            // Case 2: Bare desugared INTERSECT LeftSemi join (e.g. outer INTERSECT in a 3-way
            // chain whose outer Aggregate(distinct) was already elided because `left` is unique).
            // The right build side is existential-only so shrinking repetitive `right` is always
            // exact.
            if is_null_safe_intersect_join(&node)
                && let LogicalPlan::Join { right, .. } = &mut node
            {
                let changed = try_shrink_input(right, stats);
                return Ok(Transformed {
                    data: node,
                    transformed: changed,
                });
            }

            Ok(Transformed::no(node))
        })?;
        let out_id = (!result.transformed).then_some(root_id);
        Ok((result.data, result.transformed, out_id))
    }
}
