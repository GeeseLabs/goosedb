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

use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::expr_is_infallible;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::memo::CteEnv;
use goose_ir::memo::FastMap;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::plan::validate_default_groups_with_sets;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::expr_proven_numeric_bound;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::sum_bound;
use goose_ir::split_conjunction;

use super::bindings::ExprKey;
use super::bindings::column_id;
use super::bindings::expr_has_subquery_or_outer;
use super::bindings::map_columns;
use super::bindings::push_child_filter;
use super::bindings::resolved_col_ref;
use super::bindings::slot;
use super::bindings::wrap_filter;
use super::disjunction::fold_equalities;
use super::disjunction::scan_bounds;
use super::disjunction::side_predicate_by;
use super::equivalence::Enforced;
use super::offset;
use crate::OptimizerRule;
use crate::algebra::CteBlockAnalysis;
use crate::algebra::SafeCtes;
use crate::algebra::derive_node_props;
use crate::algebra::join_exprs_safe;
use crate::algebra::join_exprs_safe_with_output;
use crate::algebra::node_is_infallible;
use crate::algebra::node_is_infallible_with_schemas;
use crate::algebra::node_is_structurally_infallible;
use crate::algebra::node_is_structurally_infallible_with_schemas;
use crate::algebra::plan_is_infallible_memo;
use crate::algebra::plan_is_structurally_infallible;
use crate::algebra::plan_is_structurally_infallible_memo;
use crate::algebra::restore_scope;

/// Pushes predicates down through `Project`, `Aggregate` (group keys only),
/// `Join` (respecting outer-join semantics and extracting equijoin keys), and into
/// `TableScan.filters`.
pub struct PredicatePushdown;

impl OptimizerRule for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let mut analysis = CteBlockAnalysis::analyze(&plan);
        let mut root_scope = HashMap::new();
        let mut structural_scope = HashMap::new();
        let empty_env = CteEnv::empty();
        let out = push_in_scope(
            plan,
            &mut root_scope,
            &mut structural_scope,
            &HashMap::new(),
            &mut analysis,
            true,
            false,
            None,
            stats,
            None,
            NodeMemoHint::None,
            ScopeId::EMPTY,
            &empty_env,
        )?;
        Ok((out.plan.data, out.plan.transformed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        let mut analysis = CteBlockAnalysis::analyze_with_memo(&plan, root_id, memo);
        let mut root_scope = HashMap::new();
        let mut structural_scope = HashMap::new();
        let empty_env = CteEnv::empty();
        let out = push_in_scope(
            plan,
            &mut root_scope,
            &mut structural_scope,
            &HashMap::new(),
            &mut analysis,
            true,
            false,
            None,
            stats,
            Some(memo),
            NodeMemoHint::Exact(root_id),
            ScopeId::EMPTY,
            &empty_env,
        )?;
        Ok((out.plan.data, out.plan.transformed, out.out_id))
    }
}

#[derive(Clone, Copy, Default)]
enum NodeMemoHint {
    #[default]
    None,
    /// Exact `PlanId` of this node (untouched since interning).
    Exact(PlanId),
    /// Freshly-pushed `Filter { input, .. }` whose `input` has exact `PlanId`.
    FilterInput(PlanId),
}

fn push_child_filter_tracked(
    child: &mut LogicalPlan,
    predicates: Vec<Expr>,
    analysis: &mut CteBlockAnalysis,
) -> bool {
    if predicates.is_empty() {
        return false;
    }
    let old_safe = analysis.forget_node(child);
    let changed = push_child_filter(child, predicates);
    if changed
        && let Some(safe) = old_safe
        && let LogicalPlan::Filter { input, .. } = child
    {
        analysis.set_node_safe(input.as_ref(), safe);
    }
    changed
}

struct PushInScopeOut {
    plan: Transformed<LogicalPlan>,
    safe: bool,
    struct_safe: bool,
    props: Option<LogicalProperties>,
    out_id: Option<PlanId>,
}

#[stacksafe::stacksafe]
#[expect(
    clippy::too_many_arguments,
    reason = "Tracks mutable CTE scopes, O(N) block analysis, predicate node budget, and PlanMemo"
)]
fn push_in_scope(
    mut plan: LogicalPlan,
    scope: &mut HashMap<u64, LogicalProperties>,
    structural_scope: &mut SafeCtes,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut CteBlockAnalysis,
    allow_inverse: bool,
    need_props: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    mut memo: Option<&mut PlanMemo>,
    hint: NodeMemoHint,
    scope_id: ScopeId,
    env: &CteEnv<'_>,
) -> Result<PushInScopeOut, IrError> {
    let orig_id = match hint {
        NodeMemoHint::Exact(id) => Some(id),
        _ => None,
    };
    let subtree_tag = if allow_inverse {
        crate::SUBTREE_PREDICATE_PUSHDOWN_INV
    } else {
        crate::SUBTREE_PREDICATE_PUSHDOWN_NOINV
    };
    if known_child_nodes.is_none()
        && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
    {
        let features = m.features_of(id);
        let skip = !features.intersects(
            PlanFeatures::HAS_FILTER
                .union(PlanFeatures::HAS_JOIN_CONDITION)
                .union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
        ) || m.is_stats_subtree_fixed(id, scope_id, subtree_tag);
        if skip {
            let safe = plan_is_infallible_memo(&plan, id, scope_id, env, m);
            let struct_safe = plan_is_structurally_infallible_memo(&plan, id, scope_id, env, m);
            let props = need_props.then(|| {
                let mut p = (*m.properties_with_env(&plan, id, scope_id, env)).clone();
                if matches!(&plan, LogicalPlan::WithCtes { .. }) {
                    p.infallible &= safe;
                }
                p
            });
            return Ok(PushInScopeOut {
                plan: Transformed::no(plan),
                safe,
                struct_safe,
                props,
                out_id: Some(id),
            });
        }
    }
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let orig_child_ids =
            orig_id.and_then(|id| memo.as_deref().map(|m| m.child_ids_of(id).to_vec()));
        let with_ptr = ctes.as_ptr() as usize;
        let mut undo = Vec::with_capacity(ctes.len());
        let mut struct_undo = Vec::with_capacity(ctes.len());
        type WithCtesOutcome = (
            bool,
            bool,
            bool,
            Option<LogicalProperties>,
            Option<Vec<PlanId>>,
        );
        let outcome = (|| -> Result<WithCtesOutcome, IrError> {
            // Re-evaluating an outer definition under a shadowed ID could
            // substitute a different producer into its bounds proof.
            let mut definitions = if ctes.iter().any(|def| definitions.contains_key(&def.id)) {
                HashMap::new()
            } else {
                definitions.clone()
            };
            let mut changed = false;
            let mut safe = true;
            let mut struct_safe_all = true;
            let mut cur_scope_id = scope_id;
            let num_ctes = ctes.len();
            let mut env_defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                Vec::with_capacity(num_ctes);
            let mut new_cids: Vec<PlanId> = Vec::with_capacity(num_ctes + 1);
            let mut all_cids = memo.is_some();
            for (i, def) in ctes.iter_mut().enumerate() {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let sprev = structural_scope.remove(&def.id);
                struct_undo.push((def.id, sprev));
                definitions.remove(&def.id);
                let cte_inv = allow_inverse && !analysis.is_blocked(with_ptr, def.id);
                analysis.forget_node(&def.plan);
                let def_scope_id = memo
                    .as_deref_mut()
                    .map_or(ScopeId::EMPTY, |m| m.mask_scope(cur_scope_id, def.id));
                let def_orig_id = orig_child_ids.as_ref().map(|ids| ids[i]);
                let def_hint = def_orig_id.map_or(NodeMemoHint::None, NodeMemoHint::Exact);
                let out = if env_defs.is_empty() {
                    push_in_scope(
                        def.plan.take(),
                        scope,
                        structural_scope,
                        &definitions,
                        analysis,
                        cte_inv,
                        true,
                        None,
                        stats,
                        memo.as_deref_mut(),
                        def_hint,
                        def_scope_id,
                        env,
                    )?
                } else {
                    let def_env = CteEnv::push_defs(env, env_defs.clone());
                    push_in_scope(
                        def.plan.take(),
                        scope,
                        structural_scope,
                        &definitions,
                        analysis,
                        cte_inv,
                        true,
                        None,
                        stats,
                        memo.as_deref_mut(),
                        def_hint,
                        def_scope_id,
                        &def_env,
                    )?
                };
                safe &= out.safe;
                struct_safe_all &= out.struct_safe;
                def.plan = out.plan.data;
                changed |= out.plan.transformed;
                if let Some(m) = memo.as_deref_mut() {
                    let def_new_id = out.out_id.unwrap_or_else(|| m.intern(&def.plan));
                    cur_scope_id = m.extend_scope(cur_scope_id, def.id, def_new_id, def_scope_id);
                    env_defs.push((def.id, def_new_id, def_scope_id, &def.plan));
                    new_cids.push(def_new_id);
                }
                definitions.insert(def.id, &def.plan);
                let mut props = out.props.expect("producer facts");
                props.infallible |= out.safe;
                if out.struct_safe {
                    structural_scope.insert(def.id, props.schema.clone().expect("producer schema"));
                }
                scope.insert(def.id, props);
            }
            analysis.forget_with_ctes(with_ptr);
            analysis.forget_node(body.as_ref());
            let body_orig_id = orig_child_ids.as_ref().map(|ids| ids[num_ctes]);
            let body_hint = body_orig_id.map_or(NodeMemoHint::None, NodeMemoHint::Exact);
            let body_env = if env_defs.is_empty() {
                None
            } else {
                Some(CteEnv::push_defs(env, env_defs))
            };
            let body_out = push_in_scope(
                body.take(),
                scope,
                structural_scope,
                &definitions,
                analysis,
                allow_inverse,
                need_props,
                known_child_nodes,
                stats,
                memo.as_deref_mut(),
                body_hint,
                cur_scope_id,
                body_env.as_ref().unwrap_or(env),
            )?;
            **body = body_out.plan.data;
            if let Some(bid) = body_out.out_id {
                new_cids.push(bid);
            } else {
                all_cids = false;
            }
            let total_safe = safe && body_out.safe;
            let total_struct_safe = struct_safe_all && body_out.struct_safe;
            let body_props = body_out.props.map(|mut p| {
                p.infallible &= total_safe;
                p
            });
            Ok((
                changed || body_out.plan.transformed,
                total_safe,
                total_struct_safe,
                body_props,
                all_cids.then_some(new_cids),
            ))
        })();
        restore_scope(scope, undo);
        restore_scope(structural_scope, struct_undo);
        let (transformed, safe, struct_safe, props, new_cids) = outcome?;
        let out_id = if !transformed {
            if known_child_nodes.is_none()
                && let (Some(id), Some(m)) = (orig_id, memo)
            {
                m.set_bool_fact(id, scope_id, crate::FACT_INFALLIBLE, safe);
                m.set_bool_fact(id, scope_id, crate::FACT_STRUCT_INFALLIBLE, struct_safe);
                m.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
            }
            orig_id
        } else if let (Some(cids), Some(m)) = (new_cids, memo) {
            Some(m.intern_with_children(&plan, &cids))
        } else {
            None
        };
        return Ok(PushInScopeOut {
            plan: Transformed {
                data: plan,
                transformed,
            },
            safe,
            struct_safe,
            props,
            out_id,
        });
    }
    let (mut result, mut child_known, child_hints) = push_node(
        plan,
        scope,
        structural_scope,
        definitions,
        analysis,
        allow_inverse,
        known_child_nodes,
        stats,
        memo.as_deref_mut(),
        hint,
        scope_id,
        env,
    )?;
    if matches!(&result.data, LogicalPlan::WithCtes { .. }) {
        let next_hint = if !result.transformed {
            hint
        } else {
            NodeMemoHint::None
        };
        let mut inner = push_in_scope(
            result.data,
            scope,
            structural_scope,
            definitions,
            analysis,
            allow_inverse,
            need_props,
            child_known,
            stats,
            memo,
            next_hint,
            scope_id,
            env,
        )?;
        inner.plan.transformed |= result.transformed;
        return Ok(inner);
    }
    if let LogicalPlan::Join {
        kind, left, right, ..
    } = &mut result.data
    {
        let left_hint = child_hints.first().copied().unwrap_or(NodeMemoHint::None);
        let right_hint = child_hints.get(1).copied().unwrap_or(NodeMemoHint::None);
        let (l_out, r_out) = match kind {
            goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftAnti)
            | goose_ir::JoinKind::Asof(_) => {
                analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    right_hint,
                    scope_id,
                    env,
                )?;
                analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse && r_out.safe,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    left_hint,
                    scope_id,
                    env,
                )?;
                (l_out, r_out)
            }
            goose_ir::JoinKind::Regular(JoinType::Right) => {
                analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    left_hint,
                    scope_id,
                    env,
                )?;
                analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse && l_out.safe,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    right_hint,
                    scope_id,
                    env,
                )?;
                (l_out, r_out)
            }
            _ => {
                let l_safe_pre = if !allow_inverse {
                    false
                } else if let (NodeMemoHint::Exact(lid), Some(m)) = (left_hint, memo.as_deref_mut())
                {
                    plan_is_infallible_memo(left, lid, scope_id, env, m)
                } else {
                    analysis.is_safe_plan(left, scope)
                };
                let r_safe_pre = if !allow_inverse {
                    false
                } else if let (NodeMemoHint::Exact(rid), Some(m)) =
                    (right_hint, memo.as_deref_mut())
                {
                    plan_is_infallible_memo(right, rid, scope_id, env, m)
                } else {
                    analysis.is_safe_plan(right, scope)
                };
                analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse && r_safe_pre,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    left_hint,
                    scope_id,
                    env,
                )?;
                analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    scope,
                    structural_scope,
                    definitions,
                    analysis,
                    allow_inverse && l_safe_pre,
                    need_props,
                    None,
                    stats,
                    memo.as_deref_mut(),
                    right_hint,
                    scope_id,
                    env,
                )?;
                (l_out, r_out)
            }
        };
        **left = l_out.plan.data;
        **right = r_out.plan.data;
        result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
        let child_schemas = match (l_out.out_id, r_out.out_id, memo.as_deref()) {
            (Some(lid), Some(rid), Some(m)) => Some([m.schema_of(lid), m.schema_of(rid)]),
            _ => None,
        };
        let safe = l_out.safe
            && r_out.safe
            && match &child_schemas {
                Some(cs) => node_is_infallible_with_schemas(&result.data, scope, cs),
                None => node_is_infallible(&result.data, scope),
            };
        let struct_safe = l_out.struct_safe
            && r_out.struct_safe
            && match &child_schemas {
                Some(cs) => {
                    node_is_structurally_infallible_with_schemas(&result.data, structural_scope, cs)
                }
                None => node_is_structurally_infallible(&result.data, structural_scope),
            };
        let props = need_props.then(|| {
            LogicalProperties::from_children(
                &result.data,
                vec![
                    l_out.props.expect("left facts"),
                    r_out.props.expect("right facts"),
                ],
            )
        });
        let out_id = if !result.transformed {
            if known_child_nodes.is_none()
                && let (Some(id), Some(m)) = (orig_id, memo)
            {
                m.set_bool_fact(id, scope_id, crate::FACT_INFALLIBLE, safe);
                m.set_bool_fact(id, scope_id, crate::FACT_STRUCT_INFALLIBLE, struct_safe);
                m.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
            }
            orig_id
        } else if let (Some(lid), Some(rid), Some(m)) = (l_out.out_id, r_out.out_id, memo) {
            Some(m.intern_with_children(&result.data, &[lid, rid]))
        } else {
            None
        };
        return Ok(PushInScopeOut {
            plan: result,
            safe,
            struct_safe,
            props,
            out_id,
        });
    }
    for child in result.data.children() {
        analysis.forget_node(child);
    }
    let mut all_safe = true;
    let mut all_struct_safe = true;
    let mut child_props = Vec::new();
    let mut child_idx = 0usize;
    let mut new_cids: Vec<PlanId> = Vec::with_capacity(child_hints.len());
    let mut all_cids = memo.is_some();
    let mut children = goose_ir::map_plan_children(result.data, |p| {
        let next_known = child_known.take();
        let chint = child_hints
            .get(child_idx)
            .copied()
            .unwrap_or(NodeMemoHint::None);
        child_idx += 1;
        let out = push_in_scope(
            p,
            scope,
            structural_scope,
            definitions,
            analysis,
            allow_inverse,
            need_props,
            next_known,
            stats,
            memo.as_deref_mut(),
            chint,
            scope_id,
            env,
        )?;
        all_safe &= out.safe;
        all_struct_safe &= out.struct_safe;
        if need_props {
            child_props.push(out.props.expect("child facts"));
        }
        if let Some(cid) = out.out_id {
            new_cids.push(cid);
        } else {
            all_cids = false;
        }
        Ok(out.plan)
    })?;
    children.transformed |= result.transformed;
    let child_schemas = (all_cids && !new_cids.is_empty())
        .then(|| {
            memo.as_deref().map(|m| {
                new_cids
                    .iter()
                    .map(|&cid| m.schema_of(cid))
                    .collect::<Vec<_>>()
            })
        })
        .flatten();
    let safe = all_safe
        && match &child_schemas {
            Some(cs) => node_is_infallible_with_schemas(&children.data, scope, cs),
            None => node_is_infallible(&children.data, scope),
        };
    let struct_safe = all_struct_safe
        && match &child_schemas {
            Some(cs) => {
                node_is_structurally_infallible_with_schemas(&children.data, structural_scope, cs)
            }
            None => node_is_structurally_infallible(&children.data, structural_scope),
        };
    let props = need_props.then(|| derive_node_props(&children.data, scope, child_props));
    let out_id = if !children.transformed {
        if known_child_nodes.is_none()
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_INFALLIBLE, safe);
            m.set_bool_fact(id, scope_id, crate::FACT_STRUCT_INFALLIBLE, struct_safe);
            m.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
        }
        orig_id
    } else if all_cids && let Some(m) = memo {
        Some(m.intern_with_children(&children.data, &new_cids))
    } else {
        None
    };
    Ok(PushInScopeOut {
        plan: children,
        safe,
        struct_safe,
        props,
        out_id,
    })
}

/// Zero-allocation pre-check for `Join.condition` pushdown: returns `false` only when
/// every conjunct is guaranteed not to be pushed to either side (e.g., pure two-sided
/// equijoin keys `l.k = r.k` over bound schemas).
fn condition_may_have_pushable_conjunct(
    cond: &Expr,
    ls: &Schema,
    rs: &Schema,
    push_left: bool,
    push_right: bool,
) -> bool {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = cond
    {
        return condition_may_have_pushable_conjunct(left, ls, rs, push_left, push_right)
            || condition_may_have_pushable_conjunct(right, ls, rs, push_left, push_right);
    }
    let mut saw_left = false;
    let mut saw_right = false;
    let mut ambiguous = false;
    cond.any_expr(&mut |e| {
        let Expr::Column { id, .. } = e else {
            return false;
        };
        if !id.is_bound() {
            ambiguous = true;
            return true;
        }
        let in_l = ls.fields.iter().any(|f| f.id == Some(*id));
        let in_r = rs.fields.iter().any(|f| f.id == Some(*id));
        match (in_l, in_r) {
            (true, false) => saw_left = true,
            (false, true) => saw_right = true,
            _ => {
                ambiguous = true;
                return true;
            }
        }
        false
    });
    if ambiguous {
        return true;
    }
    match (saw_left, saw_right) {
        (true, false) => push_left,
        (false, true) => push_right,
        _ => false,
    }
}

type PushdownStep = (Transformed<LogicalPlan>, Option<usize>, Vec<NodeMemoHint>);

#[expect(
    clippy::too_many_arguments,
    reason = "Forwards CTE scopes, precomputed safety analysis, predicate node budget, and PlanMemo"
)]
fn push_node(
    mut node: LogicalPlan,
    scope: &mut HashMap<u64, LogicalProperties>,
    structural_scope: &mut SafeCtes,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut CteBlockAnalysis,
    allow_inverse: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    mut memo: Option<&mut PlanMemo>,
    hint: NodeMemoHint,
    scope_id: ScopeId,
    env: &CteEnv<'_>,
) -> Result<PushdownStep, IrError> {
    let orig_id = match hint {
        NodeMemoHint::Exact(id) => Some(id),
        _ => None,
    };
    let default_hints = |m: Option<&PlanMemo>| -> Vec<NodeMemoHint> {
        match (hint, m) {
            (NodeMemoHint::Exact(id), Some(m)) => m
                .child_ids_of(id)
                .iter()
                .copied()
                .map(NodeMemoHint::Exact)
                .collect(),
            (NodeMemoHint::FilterInput(iid), _) => vec![NodeMemoHint::Exact(iid)],
            _ => Vec::new(),
        }
    };
    match &mut node {
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } if condition.is_some() => {
            let cids = orig_id.and_then(|id| memo.as_deref().map(|m| m.child_ids_of(id).to_vec()));
            let ls_arc = cids
                .as_ref()
                .and_then(|ids| memo.as_deref().map(|m| m.schema_of(ids[0])));
            let rs_arc = cids
                .as_ref()
                .and_then(|ids| memo.as_deref().map(|m| m.schema_of(ids[1])));
            let ls = match &ls_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => left.schema_ref(),
            };
            let rs = match &rs_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => right.schema_ref(),
            };
            let mut normalized = false;
            if let Some(p) = condition.as_ref()
                && offset::has_additive_equality(p)
                && p.is_deterministic_scalar()
            {
                let columns = JoinColumns::from_schemas(
                    Cow::Borrowed(ls.as_ref()),
                    Cow::Borrowed(rs.as_ref()),
                    None,
                );
                let mut updated = Vec::new();
                for c in split_conjunction(p.clone()) {
                    if let Some(separated) = offset::separate_additive_equality(
                        &c,
                        left,
                        right,
                        &columns,
                        definitions,
                        stats,
                        &mut analysis.bounds,
                    ) {
                        updated.push(separated);
                        normalized = true;
                    } else {
                        updated.push(c);
                    }
                }
                if normalized {
                    *condition = combine_conjunction(updated);
                }
            }
            // ON controls matching. A one-sided predicate can discard rows only
            // on sides whose unmatched rows would already disappear.
            let (push_left, push_right) = match kind {
                goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::LeftSemi) => (true, true),
                goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftAnti) => (false, true),
                goose_ir::JoinKind::Regular(JoinType::Right) => (true, false),
                _ => {
                    drop((ls, rs));
                    let hints = default_hints(memo.as_deref());
                    return Ok((
                        Transformed {
                            data: node,
                            transformed: normalized,
                        },
                        None,
                        hints,
                    ));
                }
            };
            let p = condition.as_ref().unwrap();
            if !condition_may_have_pushable_conjunct(p, &ls, &rs, push_left, push_right)
                || !p.is_deterministic_scalar()
                || !if allow_inverse {
                    expr_is_infallible(p, Some(&ls.merge(&rs)))
                } else {
                    p.is_infallible()
                }
            {
                drop((ls, rs));
                let hints = default_hints(memo.as_deref());
                return Ok((
                    Transformed {
                        data: node,
                        transformed: normalized,
                    },
                    None,
                    hints,
                ));
            }
            // An emptied input may also skip the other side's hash keys or input.
            // Preserve errors from both evaluation domains; on blocked outer-join
            // paths (`!allow_inverse`), stay within `main`'s structural eligibility
            // so newly pushed ON predicates cannot enter fallible outer targets.
            let eligible = if allow_inverse {
                if let (Some(cids), Some(m)) = (&cids, memo.as_deref_mut()) {
                    let lsafe = plan_is_infallible_memo(left, cids[0], scope_id, env, m);
                    let rsafe = plan_is_infallible_memo(right, cids[1], scope_id, env, m);
                    join_exprs_safe(&ls, &rs, condition.as_ref()) && lsafe && rsafe
                } else {
                    join_exprs_safe(&ls, &rs, condition.as_ref())
                        && analysis.is_safe_plan(left, scope)
                        && analysis.is_safe_plan(right, scope)
                }
            } else {
                let (on, _) =
                    goose_ir::split_join_condition_with(condition.as_ref(), &ls, &rs, |_| true);
                let on_ok = on.iter().all(|(l, r)| {
                    l.is_infallible() && r.is_infallible() && l.get_type() == r.get_type()
                });
                if !on_ok {
                    false
                } else if let (Some(cids), Some(m)) = (&cids, memo.as_deref_mut()) {
                    plan_is_structurally_infallible_memo(left, cids[0], scope_id, env, m)
                        && plan_is_structurally_infallible_memo(right, cids[1], scope_id, env, m)
                } else {
                    plan_is_structurally_infallible(left, structural_scope)
                        && plan_is_structurally_infallible(right, structural_scope)
                }
            };
            if !eligible {
                drop((ls, rs));
                let hints = default_hints(memo.as_deref());
                return Ok((
                    Transformed {
                        data: node,
                        transformed: normalized,
                    },
                    None,
                    hints,
                ));
            }
            let columns = JoinColumns::from_schemas(Cow::Borrowed(&ls), Cow::Borrowed(&rs), None);
            let mut legacy_keys = None;
            let (mut l, mut r, mut keep) = (vec![], vec![], vec![]);
            for c in split_conjunction(condition.take().unwrap()) {
                let side = columns.side(&c);
                let legacy_ok = allow_inverse || {
                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                    legacy_join_side(&c, lk, rk) == side
                };
                match side {
                    JoinSide::Left if push_left && legacy_ok => l.push(c),
                    JoinSide::Right if push_right && legacy_ok => r.push(c),
                    _ => keep.push(c),
                }
            }
            drop(columns);
            drop((ls, rs));
            *condition = combine_conjunction(keep);
            let l_was_filter = matches!(left.as_ref(), LogicalPlan::Filter { .. });
            let r_was_filter = matches!(right.as_ref(), LogicalPlan::Filter { .. });
            let l_inner_id = cids.as_ref().and_then(|ids| {
                l_was_filter
                    .then(|| memo.as_deref().map(|m| m.child_ids_of(ids[0])[0]))
                    .flatten()
            });
            let r_inner_id = cids.as_ref().and_then(|ids| {
                r_was_filter
                    .then(|| memo.as_deref().map(|m| m.child_ids_of(ids[1])[0]))
                    .flatten()
            });
            let lc = push_child_filter_tracked(left, l, analysis);
            let rc = push_child_filter_tracked(right, r, analysis);
            let changed = normalized | lc | rc;
            let child_hints = if let Some(ids) = cids {
                let lh = if !lc {
                    NodeMemoHint::Exact(ids[0])
                } else if matches!(left.as_ref(), LogicalPlan::Filter { .. }) {
                    NodeMemoHint::FilterInput(l_inner_id.unwrap_or(ids[0]))
                } else {
                    NodeMemoHint::None
                };
                let rh = if !rc {
                    NodeMemoHint::Exact(ids[1])
                } else if matches!(right.as_ref(), LogicalPlan::Filter { .. }) {
                    NodeMemoHint::FilterInput(r_inner_id.unwrap_or(ids[1]))
                } else {
                    NodeMemoHint::None
                };
                vec![lh, rh]
            } else {
                Vec::new()
            };
            Ok((
                Transformed {
                    data: node,
                    transformed: changed,
                },
                None,
                child_hints,
            ))
        }
        LogicalPlan::Filter { input, predicate } => {
            let input_id = match (hint, memo.as_deref()) {
                (NodeMemoHint::Exact(id), Some(m)) => Some(m.child_ids_of(id)[0]),
                (NodeMemoHint::FilterInput(iid), Some(_)) => Some(iid),
                _ => None,
            };
            let mut saved_children: Vec<(usize, PlanId, Option<PlanId>)> = Vec::new();
            if let (Some(iid), Some(m)) = (input_id, memo.as_deref_mut())
                && !matches!(input.as_ref(), LogicalPlan::WithCtes { .. })
            {
                let gids: Vec<PlanId> = m.child_ids_of(iid).to_vec();
                saved_children.reserve(gids.len());
                for (child, gid) in input.children().into_iter().zip(gids) {
                    let safe = plan_is_infallible_memo(child, gid, scope_id, env, m);
                    analysis.set_node_safe(child, safe);
                    let inner_gid = matches!(child, LogicalPlan::Filter { .. })
                        .then(|| m.child_ids_of(gid).first().copied())
                        .flatten();
                    saved_children.push((child as *const LogicalPlan as usize, gid, inner_gid));
                }
            }
            let input_schema_arc =
                input_id.and_then(|iid| memo.as_deref().map(|m| m.schema_of(iid)));
            let norm = match &input_schema_arc {
                Some(s) => normalize_predicate(predicate.take(), s)?,
                None => normalize_predicate(predicate.take(), &input.schema_ref())?,
            };
            analysis.forget_node(input.as_ref());
            let (mut result, next_known) = push_filter_through(
                input.take(),
                norm.data,
                scope,
                definitions,
                analysis,
                allow_inverse,
                known_child_nodes,
                stats,
            )?;
            let pushed = result.transformed;
            result.transformed |= norm.transformed;
            let child_hints = if !pushed {
                input_id
                    .map(|iid| vec![NodeMemoHint::Exact(iid)])
                    .unwrap_or_default()
            } else if !saved_children.is_empty()
                && !matches!(&result.data, LogicalPlan::Filter { .. })
            {
                result
                    .data
                    .children()
                    .into_iter()
                    .map(|c| {
                        let ptr = c as *const LogicalPlan as usize;
                        if let Some(&(_, gid, inner_gid)) =
                            saved_children.iter().find(|&&(p, _, _)| p == ptr)
                        {
                            if !matches!(c, LogicalPlan::TableScan(_)) && analysis.has_node_safe(c)
                            {
                                NodeMemoHint::Exact(gid)
                            } else if let LogicalPlan::Filter { input: cin, .. } = c
                                && analysis.has_node_safe(cin)
                            {
                                NodeMemoHint::FilterInput(inner_gid.unwrap_or(gid))
                            } else {
                                NodeMemoHint::None
                            }
                        } else {
                            NodeMemoHint::None
                        }
                    })
                    .collect()
            } else {
                Vec::new()
            };
            Ok((result, next_known, child_hints))
        }
        _ => {
            let hints = default_hints(memo.as_deref());
            Ok((Transformed::no(node), None, hints))
        }
    }
}

pub(crate) fn normalize_predicate(
    predicate: Expr,
    schema: &Schema,
) -> Result<Transformed<Expr>, IrError> {
    let folded = super::constant_folding::fold_expr(predicate, schema)?;
    let has_or = folded.data.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        )
    });
    if !has_or {
        return Ok(folded);
    }
    let equalities = fold_equalities(folded.data, schema);
    let mut norm = factor_predicate(equalities.data, Some(schema));
    norm.transformed |= equalities.transformed || folded.transformed;
    Ok(norm)
}

fn build_pushdown_map<'a>(
    schema: &Schema,
    exprs: &'a [Expr],
    input: &Schema,
) -> Vec<Option<&'a Expr>> {
    let mut slots = vec![None; schema.len()];
    for (target, expr) in slots.iter_mut().zip(exprs) {
        let inner = expr;
        // Substitution evaluates the projected value again for surviving rows.
        if matches!(inner, Expr::Column { .. })
            || (inner.is_deterministic_scalar() && expr_is_infallible(inner, Some(input)))
        {
            *target = Some(inner);
        }
    }
    slots
}

pub(crate) const MAX_SUBSTITUTED_PREDICATE_NODES: usize = 256;

pub(crate) const MAX_PROJECTED_PREDICATE_BYTES: usize = 2 * 1024 * 1024;

fn node_bytes(e: &Expr) -> usize {
    let payload = match e {
        Expr::Literal(ScalarValue::Utf8(s)) => s.len(),
        Expr::Literal(ScalarValue::Binary(b)) => b.len(),
        Expr::Literal(ScalarValue::Variant(v)) => v.as_bytes().len(),
        Expr::Column {
            name, qualifier, ..
        }
        | Expr::OuterColumn {
            name, qualifier, ..
        } => name.len() + qualifier.as_ref().map_or(0, String::len),
        _ => 0,
    };
    size_of::<Expr>() + payload
}

pub(crate) fn predicate_bytes(predicate: &Expr) -> usize {
    let mut bytes = 0usize;
    predicate.any_expr(&mut |e| {
        bytes = bytes.saturating_add(node_bytes(e));
        bytes > MAX_PROJECTED_PREDICATE_BYTES
    });
    bytes
}

// Charge each occurrence of a replacement before cloning any of them. Missing
// bindings leave both budgets intact so an affine inverse can still be tried.
pub(super) fn substitute_columns<'a>(
    predicate: &Expr,
    replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    budget: &mut usize,
    max_bytes: &mut usize,
) -> Option<Expr> {
    let mut nodes = usize::from(*budget < MAX_SUBSTITUTED_PREDICATE_NODES);
    let mut bytes = nodes * size_of::<Expr>();
    let mut charge = |e: &Expr| {
        nodes += 1;
        bytes = bytes.saturating_add(node_bytes(e));
        nodes > *budget || bytes > *max_bytes
    };
    let stopped = predicate.any_expr(&mut |e| {
        if matches!(e, Expr::Column { .. }) {
            let Some(expr) = replacement(e) else {
                return true;
            };
            expr.any_expr(&mut charge)
        } else {
            charge(e)
        }
    });
    if bytes > *max_bytes {
        *max_bytes = 0;
        return None;
    }
    if stopped {
        return None;
    }
    #[cfg(feature = "test-utils")]
    TEST_SUBSTITUTED_BYTES.set(TEST_SUBSTITUTED_BYTES.get() + bytes);
    let mapped = map_columns(predicate, |e| replacement(e).cloned())?;
    *budget -= nodes;
    *max_bytes -= bytes;
    Some(mapped)
}

#[stacksafe::stacksafe]
pub(crate) fn existing_filter_nodes(mut plan: &LogicalPlan) -> usize {
    let mut total = 0usize;
    loop {
        match plan {
            LogicalPlan::Project { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Unnest { input, .. }
            | LogicalPlan::WithCtes { body: input, .. } => plan = input,
            LogicalPlan::Aggregate {
                input,
                default_groups,
                group_exprs,
                ..
            } if default_groups.is_empty() && !group_exprs.is_empty() => plan = input,
            LogicalPlan::Filter { input, predicate } => {
                if total > 0 {
                    total += 1;
                }
                predicate.any_expr(&mut |_| {
                    total += 1;
                    total >= MAX_SUBSTITUTED_PREDICATE_NODES
                });
                if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                    return MAX_SUBSTITUTED_PREDICATE_NODES;
                }
                plan = input;
            }
            LogicalPlan::Union { inputs, .. } => {
                let branch_max = inputs.iter().map(existing_filter_nodes).max().unwrap_or(0);
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                if !kind.is_asof()
                    && let Some(cond) = condition
                {
                    if total > 0 {
                        total += 1;
                    }
                    cond.any_expr(&mut |_| {
                        total += 1;
                        total >= MAX_SUBSTITUTED_PREDICATE_NODES
                    });
                    if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                        return MAX_SUBSTITUTED_PREDICATE_NODES;
                    }
                }
                let branch_max = existing_filter_nodes(left).max(existing_filter_nodes(right));
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            _ => return total,
        }
    }
}

/// Returns whether every field's `ColumnId` (or name when unbound) resolves back
/// to its own slot in O(W) time, including mixed-identity collisions (`x#17`
/// followed by ID-less `x`).
pub(super) fn schema_has_unique_legacy_keys(schema: &Schema) -> bool {
    let mut seen_ids = HashSet::with_capacity(schema.len());
    let mut seen_names = HashSet::with_capacity(schema.len());
    for field in &schema.fields {
        match field.id {
            Some(id) if id.is_bound() => {
                if !seen_ids.insert(id) {
                    return false;
                }
            }
            _ => {
                if seen_names.contains(field.name.as_str()) {
                    return false;
                }
            }
        }
        seen_names.insert(field.name.as_str());
    }
    true
}

/// Returns slot indices whose `ColumnId` collides with another field (duplicate
/// `ColumnId`, or an unbound field shadowed by an earlier field of the same name),
/// in O(W) time.
fn schema_legacy_key_collisions(schema: &Schema) -> HashSet<usize> {
    let mut first_key: HashMap<ColumnId, usize> = HashMap::with_capacity(schema.len());
    let mut seen_names: HashSet<&str> = HashSet::with_capacity(schema.len());
    let mut collisions = HashSet::new();
    for (i, field) in schema.fields.iter().enumerate() {
        let id = field.column_id();
        if id.is_bound() {
            if let Some(&prev) = first_key.get(&id) {
                collisions.insert(prev);
                collisions.insert(i);
            } else {
                first_key.insert(id, i);
            }
        } else if seen_names.contains(field.name.as_str()) {
            collisions.insert(i);
        }
        seen_names.insert(field.name.as_str());
    }
    collisions
}

fn conjuncts_need_new_key_proof(
    conjuncts: &[Expr],
    schema: &Schema,
    collisions: &HashSet<usize>,
) -> bool {
    conjuncts.iter().any(|c| {
        c.any_expr(&mut |e| {
            matches!(e, Expr::Column { .. })
                && slot(e, schema).is_some_and(|i| {
                    let fid = schema.field(i).column_id();
                    !fid.is_bound() || column_id(e) != Some(fid) || collisions.contains(&i)
                })
        })
    })
}

fn legacy_key_sets<'a>(
    cache: &'a mut Option<(HashSet<ColumnId>, HashSet<ColumnId>)>,
    columns: &JoinColumns,
) -> &'a (HashSet<ColumnId>, HashSet<ColumnId>) {
    cache.get_or_insert_with(|| {
        (
            columns
                .left_schema
                .fields
                .iter()
                .map(goose_ir::Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
            columns
                .right_schema
                .fields
                .iter()
                .map(goose_ir::Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
        )
    })
}

struct MappedConjunctOptions<'a> {
    coarse: Option<&'a [bool]>,
    exact_keys_only: bool,
    existing_nodes: usize,
}

/// Grouping and expansion require an infallible predicate with at least one
/// input column. Coarse grouping slots also require value equality.
fn split_mapped_conjuncts(
    conjuncts: Vec<Expr>,
    schema: &Schema,
    child: &LogicalPlan,
    slots: &[Option<&Expr>],
    options: MappedConjunctOptions<'_>,
    mut inverse: impl FnMut(&Expr) -> Option<Expr>,
) -> (Vec<Expr>, Vec<Expr>) {
    let MappedConjunctOptions {
        coarse,
        exact_keys_only,
        existing_nodes,
    } = options;
    let input_schema = child.schema_ref();
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES.saturating_sub(existing_nodes);
    let mut bytes = MAX_PROJECTED_PREDICATE_BYTES;
    let output = SchemaSlotIndex::new(schema);
    let replacement = |e: &Expr| {
        let i = output.unique_slot(e)?;
        if exact_keys_only && column_id(e) != Some(schema.field(i).column_id()) {
            return None;
        }
        *slots.get(i)?
    };
    let (push, keep) = split_ordered(conjuncts, schema, |c| {
        if budget == 0 {
            return false;
        }
        if let Some(coarse) = coarse {
            let mut referenced = false;
            let sensitive = c.any_expr(&mut |e| {
                let Some(i) = output.unique_slot(e) else {
                    return false;
                };
                referenced = true;
                coarse.get(i).copied().unwrap_or(false)
            });
            if !referenced
                || !expr_is_infallible(c, Some(schema))
                || (sensitive && !respects_value_equality(c, schema))
            {
                return false;
            }
        }
        if let Some(mapped) = substitute_columns(c, replacement, &mut budget, &mut bytes) {
            *c = mapped;
            return true;
        }
        if budget > 0
            && bytes > 0
            && let Some(inv) = inverse(c)
        {
            let mut nodes = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            inv.any_expr(&mut |_| {
                nodes += 1;
                false
            });
            let cost = predicate_bytes(&inv);
            if nodes <= budget && cost <= bytes {
                budget -= nodes;
                bytes -= cost;
                *c = inv;
                return true;
            }
        }
        false
    });
    let input = std::cell::LazyCell::new(|| SchemaSlotIndex::new(&input_schema));
    let mut seen = HashSet::with_capacity(push.len());
    let mut deduped = Vec::with_capacity(push.len());
    for expr in push {
        for part in split_conjunction(expr) {
            #[cfg(feature = "test-utils")]
            TEST_MAPPED_PARTS.with(|c| c.set(c.get() + 1));
            if !expr_is_infallible(&part, Some(&input_schema))
                || ExprKey::with_index(&part, &input).is_none_or(|key| seen.insert(key))
            {
                deduped.push(part);
            }
        }
    }
    (deduped, keep)
}

pub(super) fn branch_column(e: &Expr, schema: &Schema, branch: &Schema) -> Option<Expr> {
    let i = slot(e, schema)?;
    let field = branch.fields.get(i)?;
    if field.data_type != schema.field(i).data_type {
        return None;
    }
    resolved_col_ref(branch, i)
}

/// Whether `e` gives one result for all values that compare equal, such as -0.0
/// and 0.0. Comparisons qualify; casts and arithmetic like `1 / x` do not.
pub(crate) fn respects_value_equality(e: &Expr, schema: &Schema) -> bool {
    let safe = |e: &Expr| respects_value_equality(e, schema);
    match e {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => safe(expr),
        // Equal numbers convert to equal numbers; text renders -0.0 and 0.0 apart.
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type }
            if data_type.is_numeric() && expr.data_type(schema).is_ok_and(|ty| ty.is_numeric()) =>
        {
            safe(expr)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() || op.is_logical() => {
            safe(left) && safe(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().all(|e| safe(e)),
        Expr::InList { expr, list, .. } => safe(expr) && list.iter().all(safe),
        _ => false,
    }
}

/// A searched CASE only evaluates a division on rows satisfying its guard.
/// The guard must exclude zero for the very slot used as the divisor.
fn guarded_division(guard: &Expr, result: &Expr, schema: &Schema) -> bool {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Div,
        right,
        data_type: DataType::Float64,
    } = result
    else {
        return false;
    };
    expr_is_infallible(left, Some(schema))
        && left.data_type(schema).is_ok_and(|ty| ty.is_numeric())
        && ProvenDomain::from_predicate(guard, schema).is_some_and(|(i, domain)| {
            slot(right, schema) == Some(i)
                && matches!(domain.to_numeric_bound(),
                    Some(goose_ir::properties::NumericBound::Integer(lo, hi)) if lo > 0 || hi < 0)
        })
}

/// Stack-safe totality check for filter ordering, including guarded division.
#[stacksafe::stacksafe]
pub(crate) fn expr_is_total_for_filter(expr: &Expr, schema: &Schema) -> bool {
    let untyped_null = |e: &Expr| matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)));
    let expr_ty = |e: &Expr| {
        let t = e.get_type();
        if t == DataType::Null || matches!(e, Expr::Column { .. }) {
            e.data_type(schema).unwrap_or(DataType::Null)
        } else {
            t
        }
    };
    match expr {
        Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => expr_is_total_for_filter(expr, schema),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_logical() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == DataType::Boolean || untyped_null(left))
                && (b == DataType::Boolean || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == b
                || (a.is_numeric() && b.is_numeric())
                || untyped_null(left)
                || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr: Some(else_expr),
            data_type,
        } if operand
            .as_deref()
            .is_none_or(|t| expr_is_infallible(t, Some(schema)))
            && when_then.iter().all(|(w, t)| {
                expr_is_infallible(w, Some(schema))
                    && (expr_is_infallible(t, Some(schema))
                        || (operand.is_none()
                            && *data_type == DataType::Float64
                            && guarded_division(w, t, schema)))
            }) =>
        {
            if expr_is_infallible(else_expr, Some(schema)) {
                return true;
            }
            let is_zero = |e: &Expr| {
                matches!(
                    e,
                    Expr::Literal(v)
                        if v.as_integer() == Some(0)
                            || matches!(v, ScalarValue::Float32(0.0) | ScalarValue::Float64(0.0))
                )
            };
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::Div,
                right,
                ..
            } = &**else_expr
            else {
                return false;
            };
            if !expr_is_infallible(left, Some(schema))
                || !left.data_type(schema).is_ok_and(|dt| dt.is_float())
                || !right.data_type(schema).is_ok_and(|dt| dt.is_float())
            {
                return false;
            }
            let Some(denom) = ExprKey::new(right, schema) else {
                return false;
            };
            let matches_denom = |e: &Expr| ExprKey::new(e, schema).as_ref() == Some(&denom);
            if let Some(target) = operand.as_deref() {
                matches_denom(target) && when_then.iter().any(|(w, _)| is_zero(w))
            } else {
                when_then.iter().any(|(w, _)| {
                    matches!(
                        w,
                        Expr::BinaryExpr {
                            left: wl,
                            op: BinaryOp::Eq,
                            right: wr,
                            ..
                        } if (matches_denom(wl) && is_zero(wr))
                            || (matches_denom(wr) && is_zero(wl))
                    )
                })
            }
        }
        _ => expr_is_infallible(expr, Some(schema)),
    }
}

/// Splits conjuncts into those `movable` below a node and those kept above it. AND
/// evaluates a conjunct only where every earlier one is not FALSE, so a conjunct that
/// can fail moves only while no earlier conjunct stays behind. Subqueries and outer
/// references always stay above.
fn split_ordered(
    conjuncts: Vec<Expr>,
    schema: &goose_ir::Schema,
    mut movable: impl FnMut(&mut Expr) -> bool,
) -> (Vec<Expr>, Vec<Expr>) {
    let (mut push, mut keep) = (Vec::new(), Vec::new());
    let mut saw_fallible_keep = false;
    for mut c in conjuncts {
        if !saw_fallible_keep
            && !expr_has_subquery_or_outer(&c)
            && (keep.is_empty() || goose_function::expr_is_infallible(&c, Some(schema)))
            && movable(&mut c)
        {
            push.push(c);
        } else {
            saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
            keep.push(c);
        }
    }
    (push, keep)
}

pub(super) fn rejected_constants<'a>(
    conjuncts: &'a [Expr],
    schema: &'a Schema,
) -> impl Fn(usize, &ScalarValue) -> bool + 'a {
    let domains: Vec<_> = conjuncts
        .iter()
        .filter_map(|c| ProvenDomain::from_predicate(c, schema))
        .collect();
    move |i, v| {
        domains.iter().any(|(slot, d)| {
            if *slot != i {
                return false;
            }
            let expected = &schema.field(i).data_type;
            if v.data_type() != *expected {
                return false;
            }
            if v.is_null() {
                return !d.may_be_null();
            }
            if matches!(v, ScalarValue::Float32(x) if x.is_nan())
                || matches!(v, ScalarValue::Float64(x) if x.is_nan())
            {
                return !d.may_be_nan();
            }
            let Some(point) = goose_ir::domain::ValueRange::point(v.clone())
                .and_then(|r| {
                    goose_ir::domain::ValueDomain::try_from_parts(
                        v.data_type(),
                        vec![r],
                        false,
                        false,
                    )
                    .ok()
                })
                .map(ProvenDomain::new)
            else {
                return false;
            };
            point.intersect(d).is_empty()
        })
    }
}

pub(crate) fn unnest_arg_is_safe_array(expr: &Expr, schema: &Schema) -> bool {
    use goose_ir::variant::VariantRef;
    let safe_literal = |v: &ScalarValue| {
        v.is_null()
            || matches!(v, ScalarValue::Variant(val)
            if matches!(val.as_ref(), VariantRef::JsonNull | VariantRef::Array(_)))
    };
    match expr {
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::MakeArray,
            args,
            ..
        } => {
            args.len() <= 1024
                && args.iter().all(|a| {
                    expr_is_infallible(a, Some(schema))
                        && a.data_type(schema).is_ok_and(|dt| {
                            !matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant)
                        })
                })
        }
        Expr::Literal(v) => safe_literal(v),
        inner => super::constant_folding::fold_expr(inner.clone(), schema)
            .is_ok_and(|folded| matches!(&folded.data, Expr::Literal(v) if safe_literal(v))),
    }
}

fn window_exprs_are_infallible(windows: &[WindowExpr], schema: &Schema) -> bool {
    use WindowFunc::*;
    windows.iter().all(|w| {
        matches!(
            w.func,
            RowNumber | Rank | DenseRank | Count | Min | Max | FirstValue | LastValue
        ) && w
            .partition_by
            .iter()
            .chain(&w.args)
            .chain(w.order_by.iter().map(|s| &s.expr))
            .chain(w.filter.as_deref())
            .all(|e| {
                // Every signed microsecond timestamp fits in an i32 count of days.
                expr_is_infallible(e, Some(schema))
                    || matches!(e,
                        Expr::Cast {expr, data_type: DataType::Date32}
                        if expr.data_type(schema).ok() == Some(DataType::TimestampMicros)
                        && expr_is_infallible(expr, Some(schema)))
            })
    })
}

fn aggr_exprs_safe_for_pushdown(
    exprs: &[Expr],
    input: &LogicalPlan,
    schema: &Schema,
    output: &Schema,
    group_len: usize,
) -> bool {
    use AggFunc::*;
    let mut max_rows = None;
    exprs.iter().enumerate().all(|(i, e)| {
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = e
        else {
            return false;
        };
        if !args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|s| &s.expr))
            .all(|e| expr_is_infallible(e, Some(schema)))
        {
            return false;
        }
        match func {
            Count | Min | Max | AnyValue | BoolAnd | BoolOr | ArgMin | ArgMax => true,
            Sum | Avg => {
                let (Some(arg), Some(out)) = (
                    args.first().and_then(|a| a.data_type(schema).ok()),
                    output.fields.get(group_len + i),
                ) else {
                    return false;
                };
                arg.is_float()
                    || out.data_type.is_float()
                    || max_rows
                        .get_or_insert_with(|| LogicalProperties::derive(input).max_rows)
                        .is_some_and(|rows| sum_bound(&arg, &out.data_type, rows as u64).is_some())
            }
            _ => false,
        }
    })
}

pub(super) fn project_siblings_infallible(
    exprs: &[Expr],
    schema: &Schema,
    props: &LogicalProperties,
) -> bool {
    exprs.iter().all(|e| {
        expr_is_infallible(e, Some(schema))
            || expr_proven_numeric_bound(e, schema, props, false).is_some()
            || offset::date_offset(e, schema, props).is_some()
    })
}

pub(crate) mod types {
    use super::*;

    #[derive(Default)]
    pub struct PartitionKeys {
        pub(super) columns: HashMap<usize, HashSet<ColumnId>>,
        pub(super) shapes: HashSet<(std::mem::Discriminant<Expr>, usize)>,
        pub(super) expressions: HashSet<ExprKey>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum JoinSide {
        Left,
        Right,
        Both,
        Neither,
        Unresolved,
    }

    pub struct JoinColumns<'a> {
        pub(super) left_schema: Cow<'a, Schema>,
        pub(super) right_schema: Cow<'a, Schema>,
        pub(super) merged: OnceCell<Schema>,
        pub(super) fast_ids: Option<FastMap<ColumnId, usize>>,
        pub(super) output: Option<(&'a Schema, usize)>,
    }
}
pub(super) use types::JoinColumns;
pub(super) use types::JoinSide;
use types::PartitionKeys;

impl PartitionKeys {
    pub fn new(keys: &[Expr], schema: &Schema) -> Self {
        let mut result = Self::default();
        for raw in keys {
            let e = raw;
            if let Some(key) = column_id(e) {
                if let Some(i) = slot(e, schema) {
                    let legacy = result.columns.entry(i).or_default();
                    if matches!(raw, Expr::Column { .. }) {
                        legacy.insert(key);
                    }
                }
            } else if let Some(key) = ExprKey::new(e, schema) {
                let mut nodes = 0;
                e.any_expr(&mut |_| {
                    nodes += 1;
                    false
                });
                result.shapes.insert((std::mem::discriminant(e), nodes));
                result.expressions.insert(key);
            }
        }
        result
    }
}

/// Store subtree sizes in the same preorder used by the top-down replacement
/// walk. Replacing a partition expression skips its entire subtree.
#[stacksafe::stacksafe]
fn subtree_sizes(e: &Expr, sizes: &mut Vec<usize>) {
    let start = sizes.len();
    sizes.push(0);
    e.any_child(|child| {
        subtree_sizes(child, sizes);
        false
    });
    sizes[start] = sizes.len() - start;
}

pub(crate) fn partition_filter(
    c: &Expr,
    schema: &Schema,
    child_schema: &Schema,
    partitions: &[PartitionKeys],
    mut child_infallible: impl FnMut() -> bool,
) -> bool {
    if partitions.is_empty() || expr_has_subquery_or_outer(c) {
        return false;
    }
    // Every column referenced by `c` must resolve unambiguously to a window input slot
    // (never to a window output column that shares an input column's display name).
    let child_len = child_schema.len();
    let mut only_input_cols = true;
    c.any_expr(&mut |node| {
        if matches!(node, Expr::Column { .. }) {
            let ok = super::bindings::slot(node, schema).is_some_and(|i| {
                i < child_len && super::bindings::slot(node, child_schema) == Some(i)
            });
            if !ok {
                only_input_cols = false;
                return true;
            }
        }
        false
    });
    if !only_input_cols {
        return false;
    }
    // Treat a complete partition expression as one typed input. No other column may remain.
    let mut placeholders = Schema::empty();
    let mut covered = true;
    let mut coarse = false;
    let mut needs_proof = false;
    let mut sizes = Vec::new();
    if partitions.iter().all(|keys| !keys.expressions.is_empty()) {
        subtree_sizes(c, &mut sizes);
    }
    let mut cursor = 0;
    let check = goose_ir::transform_expr_down_infallible(c.clone(), &mut |e| {
        let size = sizes.get(cursor).copied().unwrap_or(1);
        cursor += 1;
        #[cfg(feature = "test-utils")]
        TEST_PARTITION_PROBES.set(TEST_PARTITION_PROBES.get() + 1);
        let inner = &e;
        let matched = if let Some(key) = column_id(inner) {
            slot(inner, child_schema).is_some_and(|i| {
                partitions.iter().all(|keys| {
                    keys.columns.get(&i).is_some_and(|legacy| {
                        needs_proof |= !legacy.contains(&key);
                        true
                    })
                })
            })
        } else if !sizes.is_empty() && !matches!(inner, Expr::Literal(_)) {
            let nodes = size;
            let shape = (std::mem::discriminant(inner), nodes);
            partitions.iter().all(|keys| keys.shapes.contains(&shape)) && {
                #[cfg(feature = "test-utils")]
                TEST_PARTITION_KEY_NODES.set(TEST_PARTITION_KEY_NODES.get() + nodes);
                ExprKey::new(inner, child_schema).is_some_and(|key| {
                    partitions
                        .iter()
                        .all(|keys| keys.expressions.contains(&key))
                })
            }
        } else {
            false
        };
        if matched {
            let Ok(dt) = e.data_type(child_schema) else {
                covered = false;
                return Transformed::no(e);
            };
            cursor += size - 1;
            needs_proof |= !matches!(e, Expr::Column { .. });
            coarse |= !is_substitutable_eq_type(&dt);
            let field = goose_ir::Field::new(placeholders.len().to_string(), dt, true);
            let key = col_ref(&field);
            placeholders.fields.push(field);
            return Transformed::yes(key);
        }
        covered &= !matches!(e, Expr::Column { .. });
        Transformed::no(e)
    })
    .data;
    covered
        && !placeholders.is_empty()
        && (!needs_proof || child_infallible())
        && expr_is_infallible(&check, Some(&placeholders))
        && (!coarse || respects_value_equality(&check, &placeholders))
}

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_JOIN_OUTPUT_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_SUBSTITUTED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_UNION_COPY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_MAPPED_PARTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PARTITION_KEY_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PARTITION_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_UNNEST_COLUMNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_FACTOR_EXPR_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_FACTOR_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_SCAN_FILTER_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PUSH_IMPLIED_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_IMPLIED_PUSHDOWNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_SINGLE_RIGHT_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CROSS_INSIDE_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PROJECT_PROPERTY_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

fn expr_slot_span(expr: &Expr, schema: &Schema) -> Option<(usize, usize)> {
    let mut span: Option<(usize, usize)> = None;
    let mut failed = false;
    expr.any_expr(&mut |e| {
        if let Expr::Column { .. } = e {
            let Some(i) = slot(e, schema) else {
                failed = true;
                return true;
            };
            span = Some(match span {
                Some((lo, hi)) => (lo.min(i), hi.max(i)),
                None => (i, i),
            });
        }
        false
    });
    (!failed).then_some(span).flatten()
}

pub(crate) fn is_cross_side_in_join(
    pred: &Expr,
    target: &LogicalPlan,
    target_schema: &Schema,
    analysis: &mut CteBlockAnalysis,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = pred
    else {
        return false;
    };
    let (Some((mut a_lo, mut a_hi)), Some((mut b_lo, mut b_hi))) = (
        expr_slot_span(a, target_schema),
        expr_slot_span(b, target_schema),
    ) else {
        return false;
    };
    let mut visited = Vec::new();
    let mut cur = target;
    let result = loop {
        let ptr = std::ptr::from_ref(cur) as usize;
        let spans = [a_lo, a_hi, b_lo, b_hi];
        if let Some(cached) = analysis.get_cross_eq(ptr, &spans) {
            break cached;
        }
        #[cfg(feature = "test-utils")]
        TEST_CROSS_INSIDE_STEPS.with(|c| c.set(c.get() + 1));
        visited.push((ptr, spans));
        match cur {
            LogicalPlan::Join {
                left: il,
                right: ir,
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                condition: icond,
                ..
            } => {
                if icond.is_some()
                    && !join_exprs_safe(&il.schema_ref(), &ir.schema_ref(), icond.as_ref())
                {
                    break false;
                }
                let lw = analysis.cached_schema_len(il);
                let a_left = a_hi < lw;
                let a_right = a_lo >= lw;
                let b_left = b_hi < lw;
                let b_right = b_lo >= lw;
                if (a_left && b_right) || (a_right && b_left) {
                    break true;
                }
                if a_left && b_left {
                    cur = il;
                } else if a_right && b_right {
                    a_lo -= lw;
                    a_hi -= lw;
                    b_lo -= lw;
                    b_hi -= lw;
                    cur = ir;
                } else {
                    break false;
                }
            }
            LogicalPlan::Filter {
                input: fin,
                predicate: fpred,
            } if expr_is_infallible(fpred, Some(&fin.schema_ref())) => {
                cur = fin;
            }
            _ => break false,
        }
    };
    for (ptr, spans) in visited {
        analysis.set_cross_eq(ptr, spans, result);
    }
    result
}

// Each set-operation edge creates a new predicate, including edges between
// binary UNION nodes. Reserve the whole fan-out before copying into the first arm.
#[stacksafe::stacksafe]
fn reserve_set_copies(plan: &LogicalPlan, remaining: &mut usize) -> Result<(), ()> {
    match plan {
        LogicalPlan::Union { inputs, .. } => {
            *remaining = remaining.checked_sub(inputs.len()).ok_or(())?;
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
            condition: Some(_),
            ..
        } => {
            *remaining = remaining.checked_sub(2).ok_or(())?;
        }
        LogicalPlan::WithCtes { body, .. } => return reserve_set_copies(body, remaining),
        LogicalPlan::Limit { .. } => {
            return Ok(());
        }
        _ => {}
    }
    plan.try_for_each_child(|child| reserve_set_copies(child, remaining))
}

fn null_safe_left_to_right_map(
    filter: Option<&Expr>,
    ls: &Schema,
    rs: &Schema,
) -> (bool, HashMap<usize, usize>) {
    let mut has_null_safe = false;
    let mut map = HashMap::new();
    let Some(expr) = filter else {
        return (false, map);
    };
    for term in split_conjunction(expr.clone()) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = &term
        {
            has_null_safe = true;
            if let Some((l_idx, r_idx)) = goose_ir::properties::equal_slots(left, right, ls, rs)
                .or_else(|| goose_ir::properties::equal_slots(right, left, ls, rs))
                && is_substitutable_eq_type(&ls.field(l_idx).data_type)
            {
                map.insert(l_idx, r_idx);
            }
        }
    }
    (has_null_safe, map)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Forwards CTE scopes, precomputed safety analysis, and predicate node budget"
)]
fn push_filter_through(
    mut input: LogicalPlan,
    predicate: Expr,
    scope: &mut HashMap<u64, LogicalProperties>,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut CteBlockAnalysis,
    allow_inverse: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<(Transformed<LogicalPlan>, Option<usize>), IrError> {
    // A scan can recheck a predicate, and a join can multiply its input rows.
    // Keep volatile calls and their short-circuit guards together at the filter.
    if !predicate.is_deterministic_scalar() {
        return Ok((
            Transformed::no(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }),
            None,
        ));
    }
    if matches!(
        input,
        LogicalPlan::Union { .. }
            | LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
                condition: Some(_),
                ..
            }
    ) {
        let mut remaining = MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(&predicate);
        if reserve_set_copies(&input, &mut remaining).is_err() {
            return Ok((
                Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }),
                None,
            ));
        }
    }
    let conjuncts = split_conjunction(predicate.clone());
    match &mut input {
        LogicalPlan::Unnest {
            input: child,
            fields,
            outer_on,
            exprs,
        } => {
            let mut schema = child.schema();
            schema.fields.extend(fields.iter().cloned());
            let source = child.schema_ref();
            let args_safe = exprs.iter().all(|e| unnest_arg_is_safe_array(e, &source));
            let child_safe = args_safe && analysis.is_safe_plan(child, scope);
            let outer_safe = outer_on
                .as_ref()
                .is_none_or(|on| expr_is_infallible(on, Some(&schema)) && child_safe);
            let (push, keep) = split_ordered(conjuncts, &schema, |pred| {
                let mut referenced = false;
                let mut legacy = true;
                let outside = pred.any_expr(&mut |e| {
                    if !matches!(e, Expr::Column { .. }) {
                        return false;
                    }
                    #[cfg(feature = "test-utils")]
                    TEST_UNNEST_COLUMNS.set(TEST_UNNEST_COLUMNS.get() + 1);
                    referenced = true;
                    let Some(i) = slot(e, &source) else {
                        return true;
                    };
                    legacy &= column_id(e).and_then(|key| source.index_of_id(key)) == Some(i);
                    slot(e, &schema) != Some(i)
                });
                // A new binding must not filter away a non-array input or
                // suppress an error in the enclosing plan.
                let allowed = if legacy {
                    child_safe || (outer_on.is_none() && pred.is_infallible())
                } else {
                    allow_inverse && child_safe
                };
                allowed
                    && outer_safe
                    && expr_is_infallible(pred, Some(&schema))
                    && referenced
                    && !outside
            });
            let changed = push_child_filter_tracked(child, push, analysis);
            let next_known = (changed && keep.is_empty())
                .then_some(known_child_nodes)
                .flatten();
            Ok((
                Transformed {
                    data: wrap_filter(input, keep),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::Window {
            input: child,
            window_exprs,
            schema,
            ..
        } => {
            // A partition limit drops rows, so only an infallible conjunct may see them.
            let child_schema = child.schema_ref();
            let safe = window_exprs_are_infallible(window_exprs, &child_schema);
            let partitions: Vec<_> = window_exprs
                .iter()
                .map(|w| PartitionKeys::new(&w.partition_by, &child_schema))
                .collect();
            let mut cached_child_infallible: Option<bool> = None;
            let (push, keep) = split_ordered(conjuncts, schema, |c| {
                safe && partition_filter(c, schema, &child_schema, &partitions, || {
                    allow_inverse
                        && *cached_child_infallible
                            .get_or_insert_with(|| analysis.is_safe_plan(child, scope))
                })
            });
            let changed = push_child_filter_tracked(child, push, analysis);
            let next_known = (changed && keep.is_empty())
                .then_some(known_child_nodes)
                .flatten();
            Ok((
                Transformed {
                    data: wrap_filter(input, keep),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::Union { inputs, schema } => {
            let branches: Vec<_> = inputs.iter().map(LogicalPlan::schema).collect();
            let legacy_union_only =
                !allow_inverse || !inputs.iter().all(|b| analysis.is_safe_plan(b, scope));
            if legacy_union_only {
                let legacy_eligible = schema_has_unique_legacy_keys(schema)
                    && branches.iter().all(|b| {
                        b.len() == schema.len()
                            && schema
                                .fields
                                .iter()
                                .zip(&b.fields)
                                .all(|(o, f)| o.data_type == f.data_type)
                            && schema_has_unique_legacy_keys(b)
                    });
                if !legacy_eligible {
                    return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
                }
            }
            let (push, keep) = split_ordered(conjuncts, schema, |c| {
                expr_is_infallible(c, Some(schema))
                    && map_columns(c, |e| {
                        let f = schema.field(slot(e, schema)?);
                        if legacy_union_only && column_id(e) != Some(f.column_id()) {
                            return None;
                        }
                        branches
                            .iter()
                            .all(|b| branch_column(e, schema, b).is_some())
                            .then(|| col_ref(f))
                    })
                    .is_some()
            });
            let Some(pushed) = combine_conjunction(push) else {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            };
            for (branch_plan, branch) in inputs.iter_mut().zip(branches) {
                let mapped = map_columns(&pushed, |e| branch_column(e, schema, &branch)).unwrap();
                #[cfg(feature = "test-utils")]
                TEST_UNION_COPY_BYTES.set(TEST_UNION_COPY_BYTES.get() + predicate_bytes(&mapped));
                push_child_filter_tracked(branch_plan, vec![mapped], analysis);
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::TableScan(spec) if spec.limit.is_none() => {
            let schema = super::bindings::scan_schema(spec);
            let mut conjuncts = conjuncts;
            if let Some(indices) = &spec.projection {
                let projected = schema.project(indices)?;
                conjuncts
                    .retain(|e| super::bindings::same_scan_slots(e, &projected, &schema, indices));
            }
            let index = SchemaSlotIndex::new(&schema);
            let key = |e: &Expr| {
                #[cfg(feature = "test-utils")]
                TEST_SCAN_FILTER_PROBES.with(|c| c.set(c.get() + 1));
                ExprKey::with_index(e, &index)
            };
            let mut seen: HashSet<_> = spec.filters.iter().filter_map(key).collect();
            let mut added = false;
            let bounds = conjuncts
                .iter()
                .flat_map(|c| scan_bounds(c, &schema))
                .collect::<Vec<_>>();
            for c in conjuncts.into_iter().chain(bounds) {
                // Keep unresolved predicates in the executable filter only.
                if key(&c).is_some_and(|k| seen.insert(k)) {
                    spec.filters.push(c);
                    added = true;
                }
            }
            let filter_node = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            if added {
                Ok((Transformed::yes(filter_node), None))
            } else {
                Ok((Transformed::no(filter_node), None))
            }
        }
        LogicalPlan::Filter {
            input: inner,
            predicate: inner_pred,
        } => {
            let mut merged = split_conjunction(inner_pred.take());
            {
                let schema = inner.schema_ref();
                let mut seen: HashSet<_> = merged
                    .iter()
                    .filter_map(|p| ExprKey::new(p, &schema))
                    .collect();
                merged.extend(
                    conjuncts
                        .into_iter()
                        .filter(|c| ExprKey::new(c, &schema).is_none_or(|k| seen.insert(k))),
                );
            }
            let combined = combine_conjunction(merged).unwrap();
            analysis.forget_node(inner.as_ref());
            let (res, next_known) = push_filter_through(
                inner.take(),
                combined,
                scope,
                definitions,
                analysis,
                allow_inverse,
                None,
                stats,
            )?;
            Ok((Transformed::yes(res.data), next_known))
        }
        LogicalPlan::Project {
            input: proj_input,
            exprs,
            schema,
        } => {
            let source = proj_input.schema_ref();
            let mut mapping = build_pushdown_map(schema, exprs, &source);
            // A slot can be unambiguous by qualifier even when its output key
            // is duplicated. Substituting it can skip evaluation of a sibling.
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            let needs_proof = conjuncts_need_new_key_proof(&conjuncts, schema, &collisions);
            let child_safe_fast =
                needs_proof && allow_inverse && analysis.is_safe_plan(proj_input, scope);
            let mut proof = None;
            let mut prove_siblings = || {
                #[cfg(feature = "test-utils")]
                TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(c.get() + 1));
                let props = LogicalProperties::in_scope_mut(proj_input, scope);
                let siblings = project_siblings_infallible(exprs, &source, &props);
                let inverse =
                    siblings && (props.infallible || analysis.is_safe_plan(proj_input, scope));
                (props, siblings, inverse)
            };
            if needs_proof {
                // Fast path: check enclosing safety, memoized child safety, and local
                // expression infallibility before walking the subtree for LogicalProperties.
                let new_key_safe = child_safe_fast
                    && (exprs.iter().all(|e| expr_is_infallible(e, Some(&source)))
                        || proof.get_or_insert_with(&mut prove_siblings).2);
                if !new_key_safe {
                    exact_keys_only = true;
                    for (i, entry) in mapping.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            let existing = known_child_nodes.unwrap_or_else(|| existing_filter_nodes(proj_input));
            let (pushable, keep) = split_mapped_conjuncts(
                conjuncts,
                schema,
                proj_input,
                &mapping,
                MappedConjunctOptions {
                    coarse: None,
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |c| {
                    if !allow_inverse || !offset::may_invert(c, schema, exprs) {
                        return None;
                    }
                    let (props, _, inverse_safe) = proof.get_or_insert_with(&mut prove_siblings);
                    (*inverse_safe)
                        .then(|| offset::inverse(c, schema, exprs, proj_input, props))
                        .flatten()
                },
            );
            if !push_child_filter_tracked(proj_input, pushable, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Aggregate {
            default_groups,
            input: agg_input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let source = agg_input.schema_ref();
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            let count = default_groups.len();
            let sets_count = grouping_sets.len();
            let mut pruned = false;
            if count > 0 || sets_count > 0 {
                let valid = validate_default_groups_with_sets(
                    default_groups,
                    group_exprs,
                    grouping_sets,
                    &source,
                    schema,
                )
                .is_ok();
                if !valid
                    || !group_exprs
                        .iter()
                        .all(|e| expr_is_infallible(e, Some(&source)))
                    || !aggr_exprs_safe_for_pushdown(
                        aggr_exprs, agg_input, &source, schema, key_count,
                    )
                {
                    return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
                }
                let child_safe = analysis.is_safe_plan(agg_input, scope);
                if count > 0 && !child_safe {
                    return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
                }
                if expr_is_infallible(&predicate, Some(schema)) {
                    let rejects = rejected_constants(&conjuncts, schema);
                    if count > 0 && allow_inverse {
                        default_groups.retain(|row| {
                            !row.iter()
                                .take(key_count)
                                .enumerate()
                                .any(|(i, v)| rejects(i, v))
                        });
                    }
                    if sets_count > 0 {
                        let dead_set = |set: &goose_ir::GroupingSet| {
                            rejects(group_exprs.len(), &ScalarValue::Int64(set.id))
                                || (0..group_exprs.len()).any(|i| {
                                    !set.keys.contains(&i)
                                        && rejects(
                                            i,
                                            &ScalarValue::Null(schema.field(i).data_type.clone()),
                                        )
                                })
                        };
                        if grouping_sets.iter().all(dead_set) {
                            if child_safe && allow_inverse && default_groups.is_empty() {
                                analysis.forget_subtree(agg_input);
                                return Ok((
                                    Transformed::yes(LogicalPlan::empty(schema.clone())),
                                    None,
                                ));
                            }
                        } else if default_groups.is_empty() || allow_inverse {
                            grouping_sets.retain(|set| !dead_set(set));
                        }
                    }
                }
                pruned = count != default_groups.len() || sets_count != grouping_sets.len();
                if !child_safe && sets_count > 0 {
                    return Ok((
                        Transformed {
                            data: wrap_filter(input, conjuncts),
                            transformed: pruned,
                        },
                        None,
                    ));
                }
            }
            if group_exprs.is_empty() || !default_groups.is_empty() {
                return Ok((
                    Transformed {
                        data: wrap_filter(input, conjuncts),
                        transformed: pruned,
                    },
                    None,
                ));
            }
            let mut group_map = build_pushdown_map(schema, group_exprs, &source);
            if !grouping_sets.is_empty() {
                for (i, entry) in group_map.iter_mut().take(group_exprs.len()).enumerate() {
                    if !grouping_sets.iter().all(|s| s.keys.contains(&i))
                        || (!allow_inverse && !matches!(entry, Some(Expr::Column { .. })))
                    {
                        *entry = None;
                    }
                }
            }
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            if conjuncts_need_new_key_proof(&conjuncts, schema, &collisions) {
                let agg_safe = allow_inverse
                    && (count > 0
                        || sets_count > 0
                        || (analysis.is_safe_plan(agg_input, scope)
                            && group_exprs
                                .iter()
                                .all(|e| expr_is_infallible(e, Some(&source)))
                            && aggr_exprs_safe_for_pushdown(
                                aggr_exprs, agg_input, &source, schema, key_count,
                            )));
                if !agg_safe {
                    exact_keys_only = true;
                    for (i, entry) in group_map.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            // Grouping merges -0.0 with 0.0, so aggregates see members a filter could split.
            let coarse = schema
                .fields
                .iter()
                .take(key_count)
                .map(|f| !is_substitutable_eq_type(&f.data_type))
                .collect::<Vec<_>>();
            let existing = if pruned {
                existing_filter_nodes(agg_input)
            } else {
                known_child_nodes.unwrap_or_else(|| existing_filter_nodes(agg_input))
            };
            let (pushable, keep) = split_mapped_conjuncts(
                conjuncts,
                schema,
                agg_input,
                &group_map,
                MappedConjunctOptions {
                    coarse: Some(&coarse),
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |_| None,
            );
            let pushed_child = push_child_filter_tracked(agg_input, pushable, analysis);
            if !pushed_child && !pruned {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = (keep.is_empty() && pushed_child).then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            schema,
            ..
        } => {
            // An unmatched left row may not reach this filter, so a pushed conjunct
            // must not fail on it. Newly enabled qualified/duplicate-slot
            // classifications also require both join inputs to be safe so neither
            // the left push nor subsequent equivalence propagation can suppress errors.
            let columns = JoinColumns::new(left, right, Some((schema, asof.join_type.into())));
            let mut legacy_keys = None;
            let both_sides_safe = allow_inverse
                && analysis.is_safe_plan(left, scope)
                && analysis.is_safe_plan(right, scope);
            let (push_left, keep) = split_ordered(conjuncts, schema, |c| {
                columns.side(c) == JoinSide::Left
                    && goose_function::expr_is_infallible(c, Some(schema))
                    && (both_sides_safe || {
                        let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                        legacy_join_side(c, lk, rk) == JoinSide::Left
                    })
            });
            if !push_child_filter_tracked(left, push_left, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            let mut join_type = kind.schema_join_type();
            // A WHERE restriction may remove a pair before its ON residual runs.
            let ls = left.schema();
            let rs = right.schema();
            let out_opt =
                matches!(join_type, JoinType::Inner | JoinType::Cross).then_some(schema as &Schema);
            if !join_exprs_safe_with_output(&ls, &rs, out_opt, condition.as_ref()) {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            let columns = JoinColumns::from_schemas(
                Cow::Owned(ls),
                Cow::Owned(rs),
                Some((schema, join_type)),
            );
            let mut single_right_at_most_one = None;
            let mut push_left = Vec::new();
            let mut push_right = Vec::new();
            let mut keep_above = Vec::new();
            let mut pushed_any = false;
            let mut saw_fallible_keep = false;
            let key_pair = |a: &Expr, b: &Expr| {
                let left = ExprKey::new(a, &columns.left_schema)?;
                let right = ExprKey::new(b, &columns.right_schema)?;
                Some((left, right))
            };
            type SplitState = (
                Vec<(Expr, Expr)>,
                Vec<Expr>,
                HashSet<(ExprKey, ExprKey)>,
                HashSet<ExprKey>,
            );
            let mut split_state: Option<SplitState> = None;
            let init_split_state = || {
                let (cur_on, cur_res) = super::bindings::split_join_condition_infallible(
                    condition.as_ref(),
                    &columns.left_schema,
                    &columns.right_schema,
                );
                let cur_res_parts = cur_res.map(split_conjunction).unwrap_or_default();
                let on_idx = cur_on.iter().filter_map(|(a, b)| key_pair(a, b)).collect();
                let res_idx = cur_res_parts
                    .iter()
                    .filter_map(|part| ExprKey::new(part, schema))
                    .collect();
                (cur_on, cur_res_parts, on_idx, res_idx)
            };
            let mut condition_dirty = false;
            let mut legacy_keys: Option<(HashSet<ColumnId>, HashSet<ColumnId>)> = None;
            let mut null_safe_mirror: Option<(bool, HashMap<usize, usize>)> = None;

            for mut c in conjuncts {
                let side = columns.side(&c);
                if side == JoinSide::Both
                    && !saw_fallible_keep
                    && matches!(join_type, JoinType::Inner | JoinType::Cross)
                    && let Some(separated) = offset::separate_additive_equality(
                        &c,
                        left,
                        right,
                        &columns,
                        definitions,
                        stats,
                        &mut analysis.bounds,
                    )
                {
                    c = separated;
                }
                if !expr_is_infallible(&c, Some(schema)) {
                    if saw_fallible_keep || !matches!(join_type, JoinType::Inner | JoinType::Cross)
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                    let side_safe = match side {
                        JoinSide::Both => true,
                        JoinSide::Left | JoinSide::Right => {
                            if analysis.is_safe_plan(left, scope)
                                && analysis.is_safe_plan(right, scope)
                            {
                                true
                            } else {
                                let (target, target_schema): (&LogicalPlan, &Schema) =
                                    if side == JoinSide::Left {
                                        (left, &columns.left_schema)
                                    } else {
                                        (right, &columns.right_schema)
                                    };
                                is_cross_side_in_join(&c, target, target_schema, analysis)
                            }
                        }
                        JoinSide::Neither | JoinSide::Unresolved => false,
                    };
                    if !side_safe
                        || !offset::safe_equality(
                            &c,
                            left,
                            right,
                            &columns,
                            definitions,
                            stats,
                            &mut analysis.bounds,
                        )
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                }
                if side == JoinSide::Both
                    && matches!(
                        c,
                        Expr::BinaryExpr {
                            op: BinaryOp::Or,
                            ..
                        }
                    )
                {
                    if !saw_fallible_keep {
                        let both_safe = allow_inverse
                            && analysis.is_safe_plan(left, scope)
                            && analysis.is_safe_plan(right, scope);
                        if matches!(
                            join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Left
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Left
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Left
                                })
                        }) && push_implied_in(left, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                        if matches!(
                            join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Right
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Right
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Right
                                })
                        }) && push_implied_in(right, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                    }
                    keep_above.push(c);
                    continue;
                }
                // Match SQL join-pushdown semantics on `main`: standard infallible single-side
                // filters and equijoin keys (e.g. TPC-DS Q24 `c_birth_country <> upper(ca_country)
                // AND s_zip = ca_zip AND s_market_id = 8`) still push past an earlier fallible
                // WHERE conjunct, while newly enabled duplicate-name/mixed-identity slot
                // classifications require BOTH join inputs to be infallible (so neither direct
                // pushdown nor cross-iteration equivalence propagation can reach a fallible
                // input) and no prior fallible WHERE.
                if saw_fallible_keep {
                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                    if side != legacy_join_side(&c, lk, rk) {
                        keep_above.push(c);
                        continue;
                    }
                }
                match (side, join_type) {
                    (
                        JoinSide::Left,
                        JoinType::Inner
                        | JoinType::Cross
                        | JoinType::LeftMark
                        | JoinType::LeftMarkIn
                        | JoinType::Single
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti,
                    ) => {
                        if join_type == JoinType::Single
                            && !*single_right_at_most_one.get_or_insert_with(|| {
                                #[cfg(feature = "test-utils")]
                                TEST_SINGLE_RIGHT_DERIVATIONS.with(|c| c.set(c.get() + 1));
                                LogicalProperties::in_scope_mut(right, scope)
                                    .max_rows
                                    .is_some_and(|n| n <= 1)
                            })
                        {
                            keep_above.push(c);
                            continue;
                        }
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Left {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                            && condition.is_some()
                        {
                            let (has_null_safe, ns_map) =
                                null_safe_mirror.get_or_insert_with(|| {
                                    null_safe_left_to_right_map(
                                        condition.as_ref(),
                                        &columns.left_schema,
                                        &columns.right_schema,
                                    )
                                });
                            if *has_null_safe {
                                if !analysis.is_safe_plan(left, scope)
                                    || !analysis.is_safe_plan(right, scope)
                                {
                                    keep_above.push(c);
                                    continue;
                                }
                                if c.is_deterministic_scalar()
                                    && expr_is_infallible(&c, Some(schema))
                                    && !ns_map.is_empty()
                                    && let Some(mirrored) = map_columns(&c, |e| {
                                        let l_idx = slot(e, &columns.left_schema)?;
                                        let &r_idx = ns_map.get(&l_idx)?;
                                        Some(col_ref(columns.right_schema.field(r_idx)))
                                    })
                                {
                                    let mut remaining =
                                        MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(&mirrored);
                                    if remaining >= 1
                                        && reserve_set_copies(right, &mut remaining).is_ok()
                                    {
                                        push_right.push(mirrored);
                                    }
                                }
                            }
                        }
                        push_left.push(c);
                    }
                    (JoinSide::Right, JoinType::Inner | JoinType::Cross | JoinType::Right) => {
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Right {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        push_right.push(c);
                    }
                    (JoinSide::Both, JoinType::Inner | JoinType::Cross) => {
                        if let Some(keys) = columns.equijoin(&c) {
                            if !allow_inverse
                                || saw_fallible_keep
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if !matches!(
                                    (
                                        legacy_join_side(&keys.0, lk, rk),
                                        legacy_join_side(&keys.1, lk, rk),
                                    ),
                                    (JoinSide::Left, JoinSide::Right)
                                        | (JoinSide::Right, JoinSide::Left)
                                ) {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(norm_pair) = key_pair(&keys.0, &keys.1) else {
                                keep_above.push(c);
                                continue;
                            };
                            let (cur_on, _, on_index, _) =
                                split_state.get_or_insert_with(init_split_state);
                            if on_index.insert(norm_pair) {
                                cur_on.push(keys);
                                condition_dirty = true;
                            }
                            if let goose_ir::JoinKind::Regular(jt) = kind {
                                *jt = JoinType::Inner;
                            }
                            join_type = JoinType::Inner;
                        } else {
                            if saw_fallible_keep {
                                keep_above.push(c);
                                continue;
                            }
                            if !allow_inverse
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if legacy_join_side(&c, lk, rk) != JoinSide::Both {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(nc) = ExprKey::new(&c, schema) else {
                                keep_above.push(c);
                                continue;
                            };
                            let (_, cur_res, _, filter_index) =
                                split_state.get_or_insert_with(init_split_state);
                            if filter_index.insert(nc) {
                                cur_res.push(c);
                                condition_dirty = true;
                            }
                        }
                    }
                    _ => {
                        keep_above.push(c);
                        continue;
                    }
                }
                pushed_any = true;
            }

            if !pushed_any {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }

            if condition_dirty && let Some((cur_on, cur_res, _, _)) = split_state {
                *condition = goose_ir::join_condition(cur_on, combine_conjunction(cur_res));
            }
            push_child_filter_tracked(left, push_left, analysis);
            push_child_filter_tracked(right, push_right, analysis);
            Ok((Transformed::yes(wrap_filter(input, keep_above)), None))
        }
        LogicalPlan::Sort {
            input: sort_input,
            exprs,
        } => {
            let source = sort_input.schema_ref();
            if !exprs
                .iter()
                .all(|s| expr_is_infallible(&s.expr, Some(&source)))
            {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            push_child_filter_tracked(sort_input, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        LogicalPlan::WithCtes { body, .. }
            if expr_is_infallible(&predicate, Some(&body.schema_ref())) =>
        {
            push_child_filter_tracked(body, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        _ => Ok((
            Transformed::no(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }),
            None,
        )),
    }
}

// Normalize the implied filter through the child before testing for change.
// Existing scan predicates and stacked filters deduplicate after alias substitution.
pub(crate) fn push_implied(child: &mut LogicalPlan, predicate: Expr) -> Result<bool, IrError> {
    #[cfg(feature = "test-utils")]
    TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(c.get() + 1));
    push_implied_in(child, predicate, None, None)
}

fn push_implied_in(
    child: &mut LogicalPlan,
    predicate: Expr,
    outer_analysis: Option<&mut CteBlockAnalysis>,
    scope: Option<&mut HashMap<u64, LogicalProperties>>,
) -> Result<bool, IrError> {
    let mut empty_scope;
    let scope = match scope {
        Some(s) => s,
        None => {
            empty_scope = HashMap::new();
            &mut empty_scope
        }
    };
    // Look for the form that ordinary pushdown stores, including through wrappers.
    let predicate = normalize_predicate(predicate, &child.schema_ref())?.data;
    if Enforced::all(
        split_conjunction(predicate.clone())
            .iter()
            .map(|part| super::equivalence::enforced(child, part, scope)),
    ) != Enforced::No
    {
        return Ok(false);
    }
    #[cfg(feature = "test-utils")]
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(c.get() + 1));
    let filter = LogicalPlan::Filter {
        input: Box::new(child.clone()),
        predicate,
    };
    let mut analysis = CteBlockAnalysis::analyze(&filter);
    let mut root_scope = HashMap::new();
    let mut structural_scope = HashMap::new();
    let empty_env = CteEnv::empty();
    let out = push_in_scope(
        filter,
        &mut root_scope,
        &mut structural_scope,
        &HashMap::new(),
        &mut analysis,
        false,
        false,
        None,
        None,
        None,
        NodeMemoHint::None,
        ScopeId::EMPTY,
        &empty_env,
    )?;
    if out.plan.data == *child {
        return Ok(false);
    }
    if let Some(outer) = outer_analysis {
        outer.forget_subtree(child);
    }
    *child = out.plan.data;
    Ok(true)
}

impl<'a> JoinColumns<'a> {
    // ON sees both inputs. WHERE can only use positions forwarded by the join.
    pub fn new(
        left: &LogicalPlan,
        right: &LogicalPlan,
        output: Option<(&'a Schema, JoinType)>,
    ) -> Self {
        Self::from_schemas(
            Cow::Owned(left.schema()),
            Cow::Owned(right.schema()),
            output,
        )
    }

    pub fn from_schemas(
        left_schema: Cow<'a, Schema>,
        right_schema: Cow<'a, Schema>,
        output: Option<(&'a Schema, JoinType)>,
    ) -> Self {
        let total_len = left_schema.len() + right_schema.len();
        let output = output.map(|(schema, kind)| {
            let width = match kind {
                JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single => left_schema.len(),
                JoinType::RightSemi => 0,
                _ => total_len,
            };
            (schema, width)
        });
        let fast_ids = (|| -> Option<FastMap<ColumnId, usize>> {
            let mut map = FastMap::with_capacity_and_hasher(total_len, Default::default());
            for (i, f) in left_schema.fields.iter().enumerate() {
                let id = f.column_id();
                if !id.is_bound() || map.insert(id, i).is_some() {
                    return None;
                }
            }
            let left_len = left_schema.len();
            for (j, f) in right_schema.fields.iter().enumerate() {
                let id = f.column_id();
                if !id.is_bound() || map.insert(id, left_len + j).is_some() {
                    return None;
                }
            }
            if let Some((schema, width)) = output {
                if schema.len() < width {
                    return None;
                }
                let mut seen_out = goose_ir::memo::FastSet::with_capacity_and_hasher(
                    schema.len(),
                    Default::default(),
                );
                for (i, f) in schema.fields.iter().enumerate() {
                    let id = f.column_id();
                    if !id.is_bound() || !seen_out.insert(id) {
                        return None;
                    }
                    if i < width {
                        let expected = if i < left_len {
                            &left_schema.fields[i]
                        } else {
                            &right_schema.fields[i - left_len]
                        };
                        if f.id != expected.id || f.data_type != expected.data_type {
                            return None;
                        }
                    }
                }
            }
            Some(map)
        })();
        Self {
            left_schema,
            right_schema,
            merged: OnceCell::new(),
            fast_ids,
            output,
        }
    }

    pub(super) fn left_len(&self) -> usize {
        self.left_schema.len()
    }

    pub(super) fn merged_schema(&self) -> &Schema {
        self.merged
            .get_or_init(|| self.left_schema.merge(&self.right_schema))
    }

    pub fn side(&self, expr: &Expr) -> JoinSide {
        let left_len = self.left_schema.len();
        let mut saw_left = false;
        let mut saw_right = false;
        let mut unresolved = false;
        expr.any_expr(&mut |e| {
            let Expr::Column { id, .. } = e else {
                return false;
            };
            if id.is_bound()
                && let Some(fast) = &self.fast_ids
            {
                if let Some((_, width)) = self.output {
                    #[cfg(feature = "test-utils")]
                    TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(c.get() + 1));
                    match fast.get(id).copied() {
                        Some(i) if i < width => {
                            if i < left_len {
                                saw_left = true;
                            } else {
                                saw_right = true;
                            }
                        }
                        _ => unresolved = true,
                    }
                } else {
                    match fast.get(id).copied() {
                        Some(i) if i < left_len => saw_left = true,
                        Some(_) => saw_right = true,
                        None => unresolved = true,
                    }
                }
                return unresolved;
            }
            let merged_schema = self.merged_schema();
            let merged = slot(e, merged_schema);
            if let Some((schema, width)) = self.output {
                #[cfg(feature = "test-utils")]
                TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(c.get() + 1));
                if slot(e, schema).is_none_or(|i| {
                    i >= width
                        || merged != Some(i)
                        || schema.field(i).data_type != merged_schema.field(i).data_type
                }) {
                    unresolved = true;
                    return true;
                }
            }
            match merged {
                Some(i) if i < left_len => {
                    if slot(e, &self.left_schema) == Some(i) {
                        saw_left = true;
                    } else {
                        unresolved = true;
                    }
                }
                Some(i) => {
                    if slot(e, &self.right_schema) == Some(i - left_len) {
                        saw_right = true;
                    } else {
                        unresolved = true;
                    }
                }
                None => unresolved = true,
            }
            unresolved
        });
        if unresolved {
            return JoinSide::Unresolved;
        }
        match (saw_left, saw_right) {
            (true, false) => JoinSide::Left,
            (false, true) => JoinSide::Right,
            (true, true) => JoinSide::Both,
            (false, false) => JoinSide::Neither,
        }
    }
    pub(super) fn equijoin(&self, expr: &Expr) -> Option<(Expr, Expr)> {
        let Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = expr
        else {
            return None;
        };
        let (l, r) = match (self.side(left), self.side(right)) {
            (JoinSide::Left, JoinSide::Right) => (left, right),
            (JoinSide::Right, JoinSide::Left) => (right, left),
            _ => return None,
        };
        Some(((**l).clone(), (**r).clone()))
    }
}

fn legacy_join_side(
    expr: &Expr,
    left_keys: &HashSet<ColumnId>,
    right_keys: &HashSet<ColumnId>,
) -> JoinSide {
    let mut refs = HashSet::new();
    expr.referenced_column_ids(&mut refs);
    match (!refs.is_disjoint(left_keys), !refs.is_disjoint(right_keys)) {
        (true, false) if refs.is_subset(left_keys) => JoinSide::Left,
        (false, true) if refs.is_subset(right_keys) => JoinSide::Right,
        (true, true) => JoinSide::Both,
        _ => JoinSide::Neither,
    }
}

/// Extract common conjuncts so a join key present in every OR arm can become a hash key.
/// SQL AND/OR distribution also holds for UNKNOWN.
///
/// AND evaluates its right operand only where the left is not FALSE, so hoisting a
/// conjunct ahead of the others can evaluate it on rows an arm had already rejected.
/// Even a total conjunct can suppress an earlier error in either arm.
/// A fallible conjunct needs its guards. The hoisted prefix keeps the left arm's
/// order, so `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` stays unchanged.
pub(crate) fn factor_common_conjuncts(expr: Expr) -> Result<Transformed<Expr>, IrError> {
    Ok(factor_predicate(expr, None))
}

#[derive(Clone, Copy, Default)]
struct FactorSummary {
    total: bool,
    key: Option<u32>,
    conjunction: Option<usize>,
    nodes: usize,
}

type FactorTerm = (Expr, FactorSummary);

/// Only leaves own an expression. Every other key stores local metadata and
/// the interned IDs of its immediate children in IR traversal order.
#[derive(Hash, PartialEq, Eq)]
enum InternKey {
    Leaf(ExprKey),
    Column(usize, ColumnId),
    Binary(BinaryOp, DataType, u32, u32),
    Unary(goose_ir::UnaryOp, DataType, u32),
    Cast(DataType, u32),
    TryCast(DataType, u32),
    Try(u32),
    IsNull(u32),
    IsNotNull(u32),
    Between(bool, u32, u32, u32),
    InList(bool, Vec<u32>),
    Case(DataType, bool, bool, Vec<u32>),
    Scalar(goose_ir::ScalarFunc, DataType, Vec<u32>),
    Aggregate(AggFunc, DataType, bool, bool, Vec<(bool, bool)>, Vec<u32>),
}

#[derive(Default)]
struct Factoring<'a> {
    schema: Option<&'a Schema>,
    index: Option<SchemaSlotIndex<'a>>,
    keys: HashMap<InternKey, u32>,
    conjunctions: Vec<[FactorSummary; 2]>,
    remaining: usize,
    changed: bool,
}

pub(super) fn factor_predicate(expr: Expr, schema: Option<&Schema>) -> Transformed<Expr> {
    let mut nodes = 0usize;
    let mut has_or = false;
    expr.any_expr(&mut |e| {
        nodes += 1;
        has_or |= matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        );
        false
    });
    #[cfg(feature = "test-utils")]
    TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
    if !has_or {
        return Transformed::no(expr);
    }
    let mut state = Factoring {
        schema,
        index: schema.map(SchemaSlotIndex::new),
        // Limit repeated totality checks and re-splitting rewritten conjunctions
        // to a constant number of full-tree passes across the entire predicate.
        remaining: nodes.saturating_mul(8),
        ..Default::default()
    };
    let (data, _) = state.visit(expr);
    Transformed {
        data,
        transformed: state.changed,
    }
}

impl Factoring<'_> {
    fn intern(&mut self, key: InternKey) -> Option<u32> {
        let id = u32::try_from(self.keys.len()).ok()?;
        Some(*self.keys.entry(key).or_insert(id))
    }

    fn key(&mut self, expr: &Expr, ids: Vec<u32>) -> Option<u32> {
        use InternKey as K;
        let key = match expr {
            // A positional match must also preserve the key which authorized
            // pushdown through a fallible operator.
            Expr::Column { .. } if let Some(index) = &self.index => {
                K::Column(index.unique_slot(expr)?, column_id(expr)?)
            }
            Expr::OuterColumn { .. } if self.index.is_some() => return None,
            Expr::Column { .. } | Expr::OuterColumn { .. } | Expr::Literal(_) => {
                #[cfg(feature = "test-utils")]
                TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 3);
                K::Leaf(ExprKey::unbound(expr)?)
            }
            Expr::BinaryExpr { op, data_type, .. } => {
                K::Binary(*op, data_type.clone(), ids[0], ids[1])
            }
            Expr::UnaryExpr { op, data_type, .. } => K::Unary(*op, data_type.clone(), ids[0]),
            Expr::Cast { data_type, .. } => K::Cast(data_type.clone(), ids[0]),
            Expr::TryCast { data_type, .. } => K::TryCast(data_type.clone(), ids[0]),
            Expr::Try(_) => K::Try(ids[0]),
            Expr::IsNull(_) => K::IsNull(ids[0]),
            Expr::IsNotNull(_) => K::IsNotNull(ids[0]),
            Expr::Between { negated, .. } => K::Between(*negated, ids[0], ids[1], ids[2]),
            Expr::InList { negated, .. } => K::InList(*negated, ids),
            Expr::Case {
                operand,
                else_expr,
                data_type,
                ..
            } => K::Case(
                data_type.clone(),
                operand.is_some(),
                else_expr.is_some(),
                ids,
            ),
            Expr::ScalarFunction {
                func, data_type, ..
            } => {
                if !func.is_deterministic() {
                    return None;
                }
                K::Scalar(*func, data_type.clone(), ids)
            }
            Expr::Aggregate {
                func,
                data_type,
                distinct,
                filter,
                order_by,
                ..
            } => K::Aggregate(
                *func,
                data_type.clone(),
                *distinct,
                filter.is_some(),
                order_by.iter().map(|s| (s.asc, s.nulls_first)).collect(),
                ids,
            ),
            // Never clone opaque plans or use their SQL equality as physical identity.
            Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => return None,
        };
        self.intern(key)
    }

    fn spend(&mut self, nodes: usize) -> bool {
        if nodes > self.remaining {
            return false;
        }
        self.remaining -= nodes;
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
        true
    }

    fn logical(&mut self, expr: &Expr, l: FactorSummary, r: FactorSummary) -> FactorSummary {
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } = expr
        else {
            unreachable!()
        };
        // Logical operands must be typed booleans or untyped NULL literals.
        let boolean = |e: &Expr| {
            e.get_type() == DataType::Boolean
                || matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)))
        };
        let total = l.total && r.total && boolean(left) && boolean(right);
        let key = l
            .key
            .zip(r.key)
            .and_then(|(a, b)| self.intern(InternKey::Binary(*op, data_type.clone(), a, b)));
        let conjunction = (*op == BinaryOp::And).then(|| {
            self.conjunctions.push([l, r]);
            self.conjunctions.len() - 1
        });
        FactorSummary {
            total,
            key,
            conjunction,
            nodes: 1 + l.nodes + r.nodes,
        }
    }

    #[stacksafe::stacksafe]
    fn visit(&mut self, mut expr: Expr) -> FactorTerm {
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut expr
            && op.is_logical()
        {
            let (a, l) = self.visit(left.take());
            let (b, r) = self.visit(right.take());
            **left = a;
            **right = b;
            if *op == BinaryOp::Or {
                if let Some(schema) = self.schema
                    && let Some(merged) = goose_ir::stats::merge_closed_ranges(left, right, schema)
                    // A merged range uses the field's key for both endpoints.
                    && !conjuncts_need_new_key_proof(std::slice::from_ref(&expr), schema, &HashSet::new())
                {
                    self.changed = true;
                    return self.visit(merged);
                }
                if let Some(factored) = self.factor(&mut expr, l, r) {
                    self.changed = true;
                    return factored;
                }
            }
            let summary = self.logical(&expr, l, r);
            return (expr, summary);
        }
        let mut ids = Some(Vec::new());
        let mut children_total = true;
        let mut nodes = 1;
        let expr = goose_ir::map_expr_children_infallible(expr, |child| {
            let (child, summary) = self.visit(child);
            children_total &= summary.total;
            nodes += summary.nodes;
            if let Some(key) = summary.key {
                if let Some(ids) = &mut ids {
                    ids.push(key);
                }
            } else {
                ids = None;
            }
            Transformed::no(child)
        })
        .data;
        let key = ids.and_then(|ids| self.key(&expr, ids));
        // Reuse child proofs for transparent wrappers. The general totality
        // oracle may inspect arbitrarily deep operands, so charge the entire
        // subtree before calling it. An unproven operand retains its guards.
        let total = match &expr {
            Expr::Column { .. } | Expr::OuterColumn { .. } | Expr::Literal(_) => true,
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::TryCast { .. }
            | Expr::UnaryExpr {
                op: goose_ir::UnaryOp::Not | goose_ir::UnaryOp::BitNot,
                ..
            } => children_total,
            Expr::Try(_) => key.is_some(),
            _ => {
                children_total
                    && self.spend(nodes)
                    && expr.is_infallible_with(None, true, &goose_function::scalar_is_total, None)
            }
        };
        (
            expr,
            FactorSummary {
                total,
                key,
                nodes,
                conjunction: None,
            },
        )
    }

    // Split only the summaries until we know the rewrite will succeed.
    fn conjuncts(&mut self, root: FactorSummary) -> Option<Vec<FactorSummary>> {
        let mut pending = vec![root];
        let mut keys = Vec::new();
        while let Some(term) = pending.pop() {
            if !self.spend(1) {
                return None;
            }
            if let Some(i) = term.conjunction {
                let [l, r] = self.conjunctions[i];
                pending.extend([r, l]);
            } else {
                keys.push(term);
            }
        }
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + keys.len());
        Some(keys)
    }

    fn combine(&mut self, (a, l): FactorTerm, op: BinaryOp, (b, r): FactorTerm) -> FactorTerm {
        let expr = goose_ir::binary(a, op, b);
        let summary = self.logical(&expr, l, r);
        (expr, summary)
    }

    fn factor(
        &mut self,
        expr: &mut Expr,
        l: FactorSummary,
        r: FactorSummary,
    ) -> Option<FactorTerm> {
        let Expr::BinaryExpr { left, right, .. } = expr else {
            unreachable!()
        };
        if l.conjunction.is_none() && r.conjunction.is_none() {
            #[cfg(feature = "test-utils")]
            TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + 2);
            return (l.key.is_some() && l.key == r.key && l.total == r.total)
                .then(|| (right.take(), r));
        }
        let lhs = self.conjuncts(l)?;
        let rhs = self.conjuncts(r)?;
        let matches = common_conjuncts(&lhs, &rhs)?;
        #[cfg(feature = "test-utils")]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 2 * (lhs.len() + rhs.len()) - 2);
        let mut right: Vec<_> = split_conjunction(right.take())
            .into_iter()
            .zip(rhs)
            .map(Some)
            .collect();
        let mut shared = Vec::new();
        let mut rest = Vec::new();
        for (term, matched) in split_conjunction(left.take())
            .into_iter()
            .zip(lhs)
            .zip(matches)
        {
            if let Some(i) = matched {
                shared.push(right[i].take().expect("each match is used once"));
            } else {
                rest.push(term);
            }
        }
        let mut and = |a, b| self.combine(a, BinaryOp::And, b);
        if let (Some(l), Some(r)) = (
            rest.into_iter().reduce(&mut and),
            right.into_iter().flatten().reduce(&mut and),
        ) {
            shared.push(self.combine(l, BinaryOp::Or, r));
        }
        shared
            .into_iter()
            .reduce(|a, b| self.combine(a, BinaryOp::And, b))
    }
}

fn common_conjuncts(
    left_keys: &[FactorSummary],
    right_keys: &[FactorSummary],
) -> Option<Vec<Option<usize>>> {
    // Pop duplicate matches in their original order without shifting the tail.
    let mut positions = HashMap::<_, Vec<usize>>::new();
    for (i, &FactorSummary { total, key, .. }) in right_keys.iter().enumerate().rev() {
        if let Some(key) = key {
            positions.entry((total, key)).or_default().push(i);
        }
    }
    let mut barriers = right_keys
        .iter()
        .enumerate()
        .filter_map(|(i, term)| (!term.total).then_some(i))
        .peekable();
    let mut last_left = HashMap::new();
    if barriers.peek().is_some() {
        for (i, term) in left_keys.iter().enumerate() {
            if let Some(key) = term.key {
                last_left.insert(key, i);
            }
        }
    }
    let mut taken = vec![false; right_keys.len()];
    let mut checked = 0;
    let mut matches = Vec::with_capacity(left_keys.len());
    for (k, term) in left_keys.iter().enumerate() {
        let matched = term
            .key
            .and_then(|key| positions.get_mut(&(term.total, key))?.pop());
        // Every fallible conjunct must be shared. Until the next one on the
        // right, leaving a left term behind would move it past that guard.
        if let Some(&limit) = barriers.peek() {
            if matched.is_none_or(|i| i > limit) {
                return None;
            }
            if matched == Some(limit) {
                // Earlier right-hand terms must already be shared or occur
                // later on the left. Each disjoint prefix is checked once.
                if (checked..limit).any(|i| {
                    !taken[i]
                        && right_keys[i]
                            .key
                            .as_ref()
                            .and_then(|key| last_left.get(key))
                            .is_none_or(|&j| j <= k)
                }) {
                    return None;
                }
                checked = limit + 1;
                barriers.next();
            }
        }
        if let Some(i) = matched {
            taken[i] = true;
        } else if !term.total {
            return None;
        }
        matches.push(matched);
    }
    (matches.iter().any(Option::is_some) && barriers.next().is_none()).then_some(matches)
}
