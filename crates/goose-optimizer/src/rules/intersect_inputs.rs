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
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::column_slot;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::stats::reduction::CACHED_DIMENSION_ROWS;
use goose_ir::stats::reduction::ReductionInput;
use goose_ir::stats::reduction::bare;
use goose_ir::stats::reduction::filter_input;
use goose_ir::stats::reduction::key_ndv;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::support::bindings::column_id;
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
    split_conjunction(condition.clone()).iter().all(|term| {
        matches!(
            term,
            Expr::BinaryExpr {
                op: BinaryOp::IsNotDistinctFrom,
                ..
            }
        )
    })
}

/// Whether some join below `plan` repeats rows only because of a side that supplies no output.
/// Grouping that side by its join keys first removes the same duplicates while hashing fewer
/// rows and narrower keys, and leaves the join itself less to probe.
fn reduces_below_join(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> bool {
    fn visit(plan: &LogicalPlan, output: &[ColumnId], stats: &dyn StatisticsProvider) -> bool {
        let (
            join @ LogicalPlan::Join {
                left,
                right,
                kind: JoinKind::Regular(JoinType::Inner),
                ..
            },
            _,
        ) = filter_input(plan)
        else {
            return false;
        };
        let (on, _) = join.equi_keys();
        [(left, true), (right, false)]
            .into_iter()
            .any(|(side, is_left)| {
                let schema = side.schema_ref();
                if output.iter().any(|&id| schema.index_of_id(id).is_some()) {
                    return visit(side, output, stats);
                }
                let rows = estimate_cardinality(side, Some(stats)).est_rows;
                let keys = on.iter().try_fold(1.0, |keys, (l, r)| {
                    let key = bare(if is_left { l } else { r })?;
                    Some(keys * key_ndv(side.as_ref(), key, stats)? as f64)
                });
                rows > CACHED_DIMENSION_ROWS as f64 && keys.is_some_and(|keys| rows > 2.0 * keys)
            })
    }
    let mut node = plan;
    let mut output: Vec<_> = plan.schema_ref().fields.iter().map(col_ref).collect();
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = node
    {
        for e in &mut output {
            let Some(source) = column_slot(e, schema).and_then(|i| exprs.get(i)) else {
                return false;
            };
            *e = source.clone();
        }
        node = input;
    }
    let ids: Option<Vec<_>> = output.iter().map(column_id).collect();
    ids.is_some_and(|ids| visit(node, &ids, stats))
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
    if estimate_cardinality(input, Some(stats)).est_rows > 2.0 * groups as f64
        && !reduces_below_join(input, stats)
    {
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
