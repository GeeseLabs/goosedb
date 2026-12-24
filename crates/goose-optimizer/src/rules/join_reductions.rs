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

//! Rewrites that rely on which rows can satisfy an equality join.
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::direct_slot;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_down_infallible;

use crate::OptimizerRule;
use crate::SUBTREE_JOIN_REDUCTIONS;

pub struct JoinReductions;
impl OptimizerRule for JoinReductions {
    fn name(&self) -> &'static str {
        "JoinReductions"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        self.optimize_with_memo(plan, stats, &mut memo)
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let root_id = memo.intern(&plan);
        let (plan, changed, _) = self.optimize_with_memo_id(plan, root_id, stats, memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (res, mid_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            ScopeId::EMPTY,
            Some((SUBTREE_JOIN_REDUCTIONS, true)),
            PlanFeatures::HAS_JOIN.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
            &mut |p, node_id, child_ids, memo, scope, env| {
                if let LogicalPlan::Filter { input, predicate } = &p
                    && let Some(q) = reduce(input, predicate)
                {
                    return Ok((Transformed::yes(q), None));
                }
                if is_cross_join_aggregate(&p)
                    && let Some(q) =
                        pull_scalar_cross_above_aggregate(&p, child_ids, memo, scope, env)
                {
                    return Ok((Transformed::yes(q), None));
                }
                if let Some(q) = super::membership::place(&p, stats) {
                    return Ok((Transformed::yes(q), None));
                }
                if let Some(q) = super::outer_aggregate::place(&p, stats) {
                    return Ok((Transformed::yes(q), None));
                }
                Ok((Transformed::no(p), Some(node_id)))
            },
        )?;
        // Visit newly strengthened inner joins before their children so their
        // keys can reject the next null extension in the same traversal.
        if !memo
            .features_of(mid_id)
            .intersects(PlanFeatures::HAS_NON_INNER_JOIN.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            return Ok((res.data, res.transformed, Some(mid_id)));
        }
        let outer = transform_plan_down_infallible(res.data, &mut super::outer::rewrite);
        let out_id = if outer.transformed {
            None
        } else {
            Some(mid_id)
        };
        Ok((outer.data, outer.transformed || res.transformed, out_id))
    }
}

fn is_cross_join_aggregate(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            default_groups,
            ..
        } if !group_exprs.is_empty()
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && matches!(
                input.as_ref(),
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                    condition: None,
                    ..
                }
            )
    )
}

/// Pull a cross join with an at-most-one-row scalar relation above a grouped `Aggregate`.
///
/// For non-empty `group_exprs` (without `default_groups`), multiplying `main` by 1 row of
/// `scalar` leaves every aggregate over `main` unchanged and makes `MIN(s_expr)` / `MAX(s_expr)`
/// over `scalar` equal to `s_expr`. When `scalar` emits 0 rows, both plans emit 0 rows.
/// Pulling the cross join above `Aggregate` avoids multiplying raw input rows and exposes
/// dimension joins directly to eager partial aggregation.
fn pull_scalar_cross_above_aggregate(
    plan: &LogicalPlan,
    child_ids: &[PlanId],
    memo: &mut PlanMemo,
    scope: ScopeId,
    env: &CteEnv<'_>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema,
    } = plan
    else {
        return None;
    };
    if group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let join_children = memo.child_ids_of(child_ids[0]);
    let (lid, rid) = (join_children[0], join_children[1]);
    let left_props = memo.properties_with_env(left, lid, scope, env);
    let right_props = memo.properties_with_env(right, rid, scope, env);
    let left_one = left_props.max_rows.is_some_and(|n| n <= 1);
    let right_one = right_props.max_rows.is_some_and(|n| n <= 1);
    if left_one == right_one {
        return None;
    }
    let (main, scalar) = if right_one {
        (left, right)
    } else {
        (right, left)
    };
    let ms = main.schema();
    let ss = scalar.schema();
    let main_keys: HashSet<ColumnId> = ms
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    let scalar_keys: HashSet<ColumnId> = ss
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    if main_keys.len() != ms.len()
        || scalar_keys.len() != ss.len()
        || !main_keys.is_disjoint(&scalar_keys)
    {
        return None;
    }
    let combined = ms.merge(&ss);

    for g in group_exprs {
        let mut refs = HashSet::new();
        g.referenced_ids_in(&combined, &mut refs);
        if refs.iter().any(|k| scalar_keys.contains(k)) {
            return None;
        }
    }

    enum AggPlacement {
        Main,
        LiftedScalar(Expr),
    }

    let mut main_aggrs = Vec::with_capacity(aggr_exprs.len());
    let mut main_aggr_fields = Vec::with_capacity(aggr_exprs.len());
    let mut placements = Vec::with_capacity(aggr_exprs.len());

    for (idx, a) in aggr_exprs.iter().enumerate() {
        let out_field = schema.field(group_exprs.len() + idx);
        let mut refs = HashSet::new();
        a.referenced_ids_in(&combined, &mut refs);
        let touches_main = refs.iter().any(|k| main_keys.contains(k));
        let touches_scalar = refs.iter().any(|k| scalar_keys.contains(k));
        if !touches_scalar {
            main_aggrs.push(a.clone());
            main_aggr_fields.push(out_field.clone());
            placements.push(AggPlacement::Main);
        } else if !touches_main {
            let Expr::Aggregate {
                func: AggFunc::Min | AggFunc::Max,
                filter: None,
                args,
                ..
            } = a
            else {
                return None;
            };
            if args.len() != 1 || !args[0].is_deterministic_scalar() {
                return None;
            }
            if args[0].data_type(&ss).ok().as_ref() != Some(&out_field.data_type) {
                return None;
            }
            placements.push(AggPlacement::LiftedScalar(args[0].clone()));
        } else {
            return None;
        }
    }

    let main_infallible = if right_one {
        left_props.infallible
    } else {
        right_props.infallible
    };
    if (if right_one {
        right_props.min_rows
    } else {
        left_props.min_rows
    }) == 0
        && !(group_exprs.iter().all(Expr::is_infallible)
            && main_aggrs.iter().all(Expr::is_infallible)
            && main_infallible)
    {
        return None;
    }

    let mut inner_fields = Vec::with_capacity(group_exprs.len() + main_aggr_fields.len());
    inner_fields.extend_from_slice(&schema.fields[..group_exprs.len()]);
    inner_fields.extend(main_aggr_fields);
    let inner_schema = Schema::new(inner_fields);

    let inner_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: main.clone(),
        group_exprs: group_exprs.clone(),
        grouping_sets: vec![],
        aggr_exprs: main_aggrs,
        schema: inner_schema.clone(),
    };
    let cross_schema = inner_schema.merge(&ss);
    let cross = LogicalPlan::Join {
        left: Box::new(inner_agg),
        right: scalar.clone(),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: cross_schema,
    };

    let mut proj_exprs = Vec::with_capacity(schema.len());
    for g_field in &schema.fields[..group_exprs.len()] {
        proj_exprs.push(col_ref(g_field));
    }
    for (idx, placement) in placements.into_iter().enumerate() {
        let orig_field = schema.field(group_exprs.len() + idx);
        match placement {
            AggPlacement::Main => proj_exprs.push(col_ref(orig_field)),
            AggPlacement::LiftedScalar(expr) => {
                proj_exprs.push(expr);
            }
        }
    }

    Some(LogicalPlan::Project {
        input: Box::new(cross),
        exprs: proj_exprs,
        schema: schema.clone(),
    })
}
pub(crate) fn reduce(input: &LogicalPlan, predicate: &Expr) -> Option<LogicalPlan> {
    let (join, slots) = super::outer::projected_join(input)?;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        schema,
    } = join
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, None) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.column_id())
        .collect::<HashSet<_>>()
        .len()
        != ls.len() + rs.len()
    {
        return None;
    }
    let mut predicates = split_conjunction(predicate.clone());
    let replacement = match join_type {
        JoinType::Left if !on.is_empty() && schema.len() == ls.len() + rs.len() => {
            let output = input.schema();
            // Use the right input before this join pads it. JoinType::output_columns
            // has already marked fields extended by nested outer joins nullable.
            let index = predicates.iter().position(|p| {
                let Expr::IsNull(e) = p else { return false };
                direct_slot(e, &output)
                    .and_then(|i| slots[i].checked_sub(ls.len()))
                    .is_some_and(|i| {
                        !rs.field(i).nullable
                            || on.iter().any(|(_, key)| direct_slot(key, &rs) == Some(i))
                    })
            })?;
            if !predicates[..index]
                .iter()
                .all(|p| super::bindings::total(p, &output))
            {
                return None;
            }
            predicates.remove(index);
            let anti = LogicalPlan::Join {
                left: left.clone(),
                right: right.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
                condition: condition.clone(),
                schema: ls.clone(),
            };
            let exprs = slots
                .iter()
                .zip(&output.fields)
                .map(|(&i, f)| {
                    if i < ls.len() {
                        col_ref(ls.field(i))
                    } else {
                        lit(ScalarValue::Null(f.data_type.clone()))
                    }
                })
                .collect();
            LogicalPlan::Project {
                input: Box::new(anti),
                exprs,
                schema: output,
            }
        }
        JoinType::Single
            if condition.is_none() && rs.len() == 1 && schema.len() == ls.len() + 1 =>
        {
            let field = schema.field(ls.len());
            if !field.column_id().is_bound() {
                return None;
            }
            let output = input.schema();
            // BETWEEN retains a single evaluation of its subject. Only split
            // direct column references, for which repeated reads are harmless.
            for i in (0..predicates.len()).rev() {
                if let Expr::Between {
                    expr,
                    low,
                    high,
                    negated: false,
                } = &predicates[i]
                    && [expr, low, high]
                        .iter()
                        .all(|e| direct_slot(e, &output).is_some())
                {
                    let bounds = [
                        expr.clone().gte(*low.clone()),
                        expr.clone().lte(*high.clone()),
                    ];
                    predicates.splice(i..=i, bounds);
                }
            }
            // Only a strict comparison in a top-level conjunct rejects the NULL
            // from an empty scalar. Resolve both operands before moving it.
            let (i, comparison) = predicates.iter().enumerate().find_map(|(i, p)| {
                let Expr::BinaryExpr {
                    left, op, right, ..
                } = p
                else {
                    return None;
                };
                let l = slots[direct_slot(left, &output)?];
                let r = slots[direct_slot(right, &output)?];
                (op.is_comparison()
                    && (l == ls.len()) != (r == ls.len())
                    && schema.field(l).data_type == schema.field(r).data_type)
                    .then(|| {
                        (
                            i,
                            goose_ir::binary(
                                col_ref(schema.field(l)),
                                *op,
                                col_ref(schema.field(r)),
                            ),
                        )
                    })
            })?;
            if !predicates[..i]
                .iter()
                .all(|p| super::bindings::total(p, &output))
            {
                return None;
            }
            predicates.remove(i);
            // Evaluate the scalar exactly once, retaining Single's too-many-rows check.
            let scalar = LogicalPlan::Join {
                left: Box::new(LogicalPlan::one_row()),
                right: right.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::Single),
                condition: None,
                schema: Schema::new(vec![field.clone()]),
            };
            let inner = LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(comparison),
                schema: schema.clone(),
            };
            if matches!(input, LogicalPlan::Project { .. }) {
                LogicalPlan::Project {
                    input: Box::new(inner),
                    exprs: slots.iter().map(|&i| col_ref(schema.field(i))).collect(),
                    schema: output,
                }
            } else {
                inner
            }
        }
        _ => return None,
    };
    Some(match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(replacement),
            predicate,
        },
        None => replacement,
    })
}
