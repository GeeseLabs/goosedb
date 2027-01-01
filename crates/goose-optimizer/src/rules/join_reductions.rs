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
use goose_ir::Field;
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
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::column_slot;
use goose_ir::split_conjunction_ref;
use goose_ir::transform_plan_down_infallible;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::SubtreePassTag;

pub struct JoinReductions;
impl OptimizerRule for JoinReductions {
    fn name(&self) -> &'static str {
        "JoinReductions"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::JoinReductions)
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
            Some((SubtreePassTag::JoinReductions as u8, true)),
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
                if let Some(q) = crate::support::membership::place(&p, stats, memo, scope, env) {
                    return Ok((Transformed::yes(q), None));
                }
                if let Some(q) =
                    crate::support::outer_aggregate::place(&p, child_ids, stats, memo, scope, env)
                {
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
        let outer = transform_plan_down_infallible(res.data, &mut crate::support::outer::rewrite);
        let after_outer_id = if outer.transformed {
            memo.intern(&outer.data)
        } else {
            mid_id
        };
        let (final_plan, elim_changed) = if memo
            .features_of(after_outer_id)
            .intersects(PlanFeatures::HAS_NON_INNER_JOIN.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            eliminate_unneeded_outer_joins(outer.data, memo)?
        } else {
            (outer.data, false)
        };
        let any_changed = res.transformed || outer.transformed || elim_changed;
        let out_id = if outer.transformed || elim_changed {
            None
        } else {
            Some(mid_id)
        };
        Ok((final_plan, any_changed, out_id))
    }
}

fn bound_schema_ids(schema: &Schema) -> HashSet<ColumnId> {
    schema
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect()
}

fn add_expr_ids<'a>(out: &mut HashSet<ColumnId>, exprs: impl IntoIterator<Item = &'a Expr>) {
    for expr in exprs {
        expr.referenced_column_ids(out);
    }
}

/// Eliminate `Left` / `Right` outer joins whose nullable side contributes no columns required
/// by any enclosing operator and whose equi-join keys form a proven unique key on the nullable
/// side (under full CTE-aware `PlanMemo` properties).
fn eliminate_unneeded_outer_joins(
    plan: LogicalPlan,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
    let required = bound_schema_ids(&plan.schema_ref());
    let env = CteEnv::empty();
    eliminate_outer_in(plan, &required, ScopeId::EMPTY, &env, memo)
}

#[stacksafe::stacksafe]
fn eliminate_outer_in(
    mut plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
    match &mut plan {
        LogicalPlan::Filter { input, predicate } => {
            let mut child_req = required.clone();
            predicate.referenced_column_ids(&mut child_req);
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Sort { input, exprs } => {
            let mut child_req = required.clone();
            add_expr_ids(&mut child_req, exprs.iter().map(|s| &s.expr));
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Limit { input, .. } => {
            let (new_input, changed) =
                eliminate_outer_in(input.take(), required, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let mut child_req = HashSet::new();
            for (expr, field) in exprs.iter().zip(&schema.fields) {
                if required.contains(&field.column_id())
                    || !expr.intrinsic_properties().is_deterministic()
                {
                    expr.referenced_column_ids(&mut child_req);
                }
            }
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            let mut child_req = HashSet::new();
            add_expr_ids(&mut child_req, group_exprs.iter());
            for (agg, field) in aggr_exprs.iter().zip(schema.fields.iter().skip(key_count)) {
                if required.contains(&field.column_id())
                    || !agg.intrinsic_properties().is_deterministic()
                {
                    agg.referenced_column_ids(&mut child_req);
                }
            }
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            let mut child_req = required.clone();
            add_expr_ids(
                &mut child_req,
                window_exprs.iter().flat_map(|w| w.expressions()),
            );
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            if changed {
                let win_start = schema.len().saturating_sub(window_exprs.len());
                let mut fields = new_input.schema().fields.into_vec();
                fields.extend_from_slice(&schema.fields[win_start..]);
                *schema = Schema::new(fields);
            }
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => {
            let mut child_req = required.clone();
            add_expr_ids(&mut child_req, exprs.iter().chain(outer_on.iter()));
            let (new_input, changed) =
                eliminate_outer_in(input.take(), &child_req, scope, env, memo)?;
            **input = new_input;
            Ok((plan, changed))
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            if let goose_ir::JoinKind::Regular(join_type @ (JoinType::Left | JoinType::Right)) =
                kind
            {
                let ls_ref = left.schema_ref();
                let rs_ref = right.schema_ref();
                let preserve_left = *join_type == JoinType::Left;
                let (kept, other, nullable): (&Schema, &Schema, &LogicalPlan) = if preserve_left {
                    (&ls_ref, &rs_ref, right.as_ref())
                } else {
                    (&rs_ref, &ls_ref, left.as_ref())
                };
                let kept_index = SchemaSlotIndex::new(kept);
                let other_index = SchemaSlotIndex::new(other);
                if required.iter().all(|&k| {
                    kept_index.first_by_id(k).is_some() && other_index.first_by_id(k).is_none()
                }) && condition.as_ref().is_none_or(Expr::is_deterministic_scalar)
                    && nullable.volatility() != goose_ir::Volatility::Volatile
                {
                    let (on, _) = goose_ir::split_join_condition_with(
                        condition.as_ref(),
                        &ls_ref,
                        &rs_ref,
                        |_| true,
                    );
                    let keys = on
                        .iter()
                        .map(|(l, r)| {
                            let (key, unique) = if preserve_left { (l, r) } else { (r, l) };
                            if key.data_type(kept).ok()? != unique.data_type(other).ok()? {
                                return None;
                            }
                            other_index.unique_slot(unique)
                        })
                        .collect::<Option<Vec<_>>>();
                    if let Some(k) = keys {
                        let null_id = memo.intern(nullable);
                        let facts = memo.properties_with_env(nullable, null_id, scope, env);
                        if facts.unique_on(&k) {
                            drop(ls_ref);
                            drop(rs_ref);
                            let preserved = if preserve_left {
                                left.take()
                            } else {
                                right.take()
                            };
                            let (final_preserved, _) =
                                eliminate_outer_in(preserved, required, scope, env, memo)?;
                            return Ok((final_preserved, true));
                        }
                    }
                }
            }
            let (left_req, right_req) = {
                let ls_ref = left.schema_ref();
                let rs_ref = right.schema_ref();
                kind.input_columns((&ls_ref, &rs_ref), condition.as_ref(), required)
            };
            let (new_left, lc) = eliminate_outer_in(left.take(), &left_req, scope, env, memo)?;
            let (new_right, rc) = eliminate_outer_in(right.take(), &right_req, scope, env, memo)?;
            let changed = lc || rc;
            if changed {
                let ls = new_left.schema();
                let rs = new_right.schema();
                let new_schema = match kind {
                    goose_ir::JoinKind::Asof(asof) => Schema::new(
                        JoinType::from(asof.join_type).output_columns(ls.fields, rs.fields, |f| {
                            f.nullable = true;
                        }),
                    ),
                    _ => {
                        let join_type = kind
                            .non_asof_join_type()
                            .expect("non-asof join kind has join type");
                        let mut fields =
                            join_type.output_columns(ls.fields, rs.fields, |f| f.nullable = true);
                        if join_type.appends_subquery_value() {
                            fields.extend(schema.fields.last().cloned());
                        }
                        Schema::new(fields)
                    }
                };
                *schema = new_schema;
            }
            **left = new_left;
            **right = new_right;
            Ok((plan, changed))
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut changed = false;
            let mut cur_scope = scope;
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for i in 0..ctes.len() {
                let (prev, rest) = ctes.split_at_mut(i);
                let cte = &mut rest[0];
                let def_scope = memo.mask_scope(cur_scope, cte.id);
                let prev_defs: Vec<_> = prev
                    .iter()
                    .zip(&def_meta)
                    .map(|(p, &(cid, pid, pscope))| (cid, pid, pscope, &p.plan))
                    .collect();
                let cte_env = CteEnv::push_defs(env, prev_defs);
                let cte_req = bound_schema_ids(&cte.plan.schema_ref());
                let (new_plan, c) =
                    eliminate_outer_in(cte.plan.take(), &cte_req, def_scope, &cte_env, memo)?;
                changed |= c;
                let def_id = memo.intern(&new_plan);
                def_meta.push((cte.id, def_id, def_scope));
                cur_scope = memo.extend_scope(cur_scope, cte.id, def_id, def_scope);
                cte.plan = new_plan;
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(c, &(cid, pid, pscope))| (cid, pid, pscope, &c.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let (new_body, bc) =
                eliminate_outer_in(body.take(), required, cur_scope, &body_env, memo)?;
            changed |= bc;
            **body = new_body;
            Ok((plan, changed))
        }
        LogicalPlan::Union { inputs, .. } => {
            let mut changed = false;
            for branch in inputs.iter_mut() {
                let branch_req = bound_schema_ids(&branch.schema_ref());
                let (new_branch, c) =
                    eliminate_outer_in(branch.take(), &branch_req, scope, env, memo)?;
                changed |= c;
                *branch = new_branch;
            }
            Ok((plan, changed))
        }
        LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } | LogicalPlan::CteRef { .. } => {
            Ok((plan, false))
        }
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

    for g in group_exprs {
        let mut refs = HashSet::new();
        g.referenced_column_ids(&mut refs);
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
        a.referenced_column_ids(&mut refs);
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
    let (join, slots) = crate::support::outer::projected_join(input)?;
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
    let (on, None) =
        crate::support::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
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
    let terms = split_conjunction_ref(predicate);
    let (replacement, predicates) = match join_type {
        JoinType::Left if !on.is_empty() && schema.len() == ls.len() + rs.len() => {
            let output = input.schema();
            // Use the right input before this join pads it. JoinType::output_columns
            // has already marked fields extended by nested outer joins nullable.
            let index = terms.iter().position(|p| {
                let Expr::IsNull(e) = p else { return false };
                column_slot(e, &output)
                    .and_then(|i| slots[i].checked_sub(ls.len()))
                    .is_some_and(|i| {
                        !rs.field(i).nullable
                            || on.iter().any(|(_, key)| column_slot(key, &rs) == Some(i))
                    })
            })?;
            if !terms[..index]
                .iter()
                .copied()
                .all(|p| crate::support::bindings::total(p, &output))
            {
                return None;
            }
            let predicates = terms
                .into_iter()
                .enumerate()
                .filter(|&(i, _)| i != index)
                .map(|(_, p)| p.clone())
                .collect();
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
            (
                LogicalPlan::Project {
                    input: Box::new(anti),
                    exprs,
                    schema: output,
                },
                predicates,
            )
        }
        JoinType::Single
            if condition.is_none() && rs.len() == 1 && schema.len() == ls.len() + 1 =>
        {
            let field = schema.field(ls.len());
            if !field.column_id().is_bound() {
                return None;
            }
            let mut predicates: Vec<Expr> = terms.into_iter().cloned().collect();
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
                        .all(|e| column_slot(e, &output).is_some())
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
                let l = slots[column_slot(left, &output)?];
                let r = slots[column_slot(right, &output)?];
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
                .all(|p| crate::support::bindings::total(p, &output))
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
            let plan = if matches!(input, LogicalPlan::Project { .. }) {
                LogicalPlan::Project {
                    input: Box::new(inner),
                    exprs: slots.iter().map(|&i| col_ref(schema.field(i))).collect(),
                    schema: output,
                }
            } else {
                inner
            };
            (plan, predicates)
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
