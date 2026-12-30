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

pub(crate) mod cte;
pub(crate) mod factor;
pub(crate) mod implied;
pub(crate) mod outer_semi;
pub(crate) mod push;
pub(crate) mod safety;

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction;
use goose_ir::split_conjunction_ref;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::algebra::CteBlockAnalysis;
use crate::algebra::SafeCtes;
use crate::algebra::derive_node_props;
use crate::algebra::expr_is_structurally_infallible;
use crate::algebra::join_exprs_safe;
use crate::algebra::node_is_infallible;
use crate::algebra::node_is_infallible_with_schemas;
use crate::algebra::node_is_structurally_infallible;
use crate::algebra::node_is_structurally_infallible_with_schemas;
use crate::algebra::plan_is_infallible_memo;
use crate::algebra::plan_is_structurally_infallible;
use crate::algebra::plan_is_structurally_infallible_memo;
use crate::algebra::restore_scope;
use crate::support::bindings::push_child_filter;
use crate::support::offset;

/// Pushes predicates down through `Project`, `Aggregate` (group keys only),
/// `Join` (respecting outer-join semantics and extracting equijoin keys), and into
/// `TableScan.filters`. A shared CTE definition receives the disjunction of its consumers'
/// predicates.
pub struct PredicatePushdown;

impl OptimizerRule for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::PredicatePushdown)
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
        let mut ctx = PushCtx {
            scope: &mut root_scope,
            structural_scope: &mut structural_scope,
            analysis: &mut analysis,
            stats,
            memo,
        };
        let out = push_in_scope(
            plan,
            &HashMap::new(),
            &mut ctx,
            PushArgs {
                allow_inverse: true,
                need_props: false,
                known_child_nodes: None,
                hint: NodeMemoHint::Exact(root_id),
                scope_id: ScopeId::EMPTY,
                env: &empty_env,
            },
        )?;
        Ok((out.plan.data, out.plan.transformed, out.out_id))
    }
}

pub(crate) struct PushCtx<'a> {
    pub(crate) scope: &'a mut HashMap<u64, LogicalProperties>,
    pub(crate) structural_scope: &'a mut SafeCtes,
    pub(crate) analysis: &'a mut CteBlockAnalysis,
    pub(crate) stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    pub(crate) memo: &'a mut PlanMemo,
}

#[derive(Clone, Copy)]
pub(crate) struct PushArgs<'a> {
    pub(crate) allow_inverse: bool,
    pub(crate) need_props: bool,
    pub(crate) known_child_nodes: Option<usize>,
    pub(crate) hint: NodeMemoHint,
    pub(crate) scope_id: ScopeId,
    pub(crate) env: &'a CteEnv<'a>,
}

pub(crate) struct FilterPushCtx<'a> {
    pub(crate) scope: &'a mut HashMap<u64, LogicalProperties>,
    pub(crate) definitions: &'a HashMap<u64, &'a LogicalPlan>,
    pub(crate) analysis: &'a mut CteBlockAnalysis,
    pub(crate) allow_inverse: bool,
    pub(crate) stats: Option<&'a dyn goose_ir::StatisticsProvider>,
}

#[derive(Clone, Copy, Default)]
pub(crate) enum NodeMemoHint {
    #[default]
    None,
    /// Exact `PlanId` of this node (untouched since interning).
    Exact(PlanId),
    /// Freshly-pushed `Filter { input, .. }` whose `input` has exact `PlanId`.
    FilterInput(PlanId),
}

pub(crate) fn push_child_filter_tracked(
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

pub(crate) struct PushInScopeOut {
    pub(crate) plan: Transformed<LogicalPlan>,
    pub(crate) safe: bool,
    pub(crate) struct_safe: bool,
    pub(crate) props: Option<Arc<LogicalProperties>>,
    pub(crate) out_id: Option<PlanId>,
}

#[stacksafe::stacksafe]
pub(crate) fn push_in_scope(
    mut plan: LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    ctx: &mut PushCtx<'_>,
    args: PushArgs<'_>,
) -> Result<PushInScopeOut, IrError> {
    let PushArgs {
        allow_inverse,
        need_props,
        known_child_nodes,
        hint,
        scope_id,
        env,
    } = args;
    let orig_id = match hint {
        NodeMemoHint::Exact(id) => Some(id),
        _ => None,
    };
    let subtree_tag = if allow_inverse {
        crate::SubtreePassTag::PredicatePushdownInv as u8
    } else {
        crate::SubtreePassTag::PredicatePushdownNoinv as u8
    };
    if known_child_nodes.is_none()
        && let Some(id) = orig_id
    {
        let features = ctx.memo.features_of(id);
        let skip = !features.intersects(
            PlanFeatures::HAS_FILTER
                .union(PlanFeatures::HAS_JOIN_CONDITION)
                .union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
        ) || ctx.memo.is_stats_subtree_fixed(id, scope_id, subtree_tag);
        if skip {
            let safe = plan_is_infallible_memo(&plan, id, scope_id, env, ctx.memo);
            let struct_safe =
                plan_is_structurally_infallible_memo(&plan, id, scope_id, env, ctx.memo);
            let props = need_props.then(|| {
                let mut p = ctx.memo.properties_with_env(&plan, id, scope_id, env);
                if matches!(&plan, LogicalPlan::WithCtes { .. }) && p.infallible && !safe {
                    Arc::make_mut(&mut p).infallible = false;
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
            orig_id.map(|id| crate::support::bindings::cte_children(ctx.memo, id, ctes, body));
        let with_ptr = ctes.as_ptr() as usize;
        let mut undo = Vec::with_capacity(ctes.len());
        let mut struct_undo = Vec::with_capacity(ctes.len());
        type WithCtesOutcome = (
            bool,
            bool,
            bool,
            Option<Arc<LogicalProperties>>,
            Option<Vec<PlanId>>,
        );
        let outcome = (|| -> Result<WithCtesOutcome, IrError> {
            // Re-evaluating an outer definition under a shadowed ID could
            // substitute a different producer into its bounds proof.
            let shadowed = ctes.iter().any(|def| definitions.contains_key(&def.id));
            let empty = HashMap::new();
            let enclosing = if shadowed { &empty } else { definitions };
            let mut definitions = enclosing.clone();
            let mut changed = false;
            let mut safe = true;
            let mut struct_safe_all = true;
            let mut cur_scope_id = scope_id;
            let num_ctes = ctes.len();
            let mut env_defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                Vec::with_capacity(num_ctes);
            let mut new_cids: Vec<PlanId> = Vec::with_capacity(num_ctes + 1);
            let mut all_cids = true;
            let mut states = Vec::with_capacity(num_ctes);
            for (i, def) in ctes.iter_mut().enumerate() {
                let prev = ctx.scope.remove(&def.id);
                undo.push((def.id, prev));
                let sprev = ctx.structural_scope.remove(&def.id);
                struct_undo.push((def.id, sprev));
                definitions.remove(&def.id);
                let cte_inv = allow_inverse && !ctx.analysis.is_blocked(with_ptr, def.id);
                ctx.analysis.forget_node(&def.plan);
                let def_scope_id = ctx.memo.mask_scope(cur_scope_id, def.id);
                let def_orig_id = orig_child_ids.as_ref().map(|(ids, _)| ids[i]);
                let def_hint = def_orig_id.map_or(NodeMemoHint::None, NodeMemoHint::Exact);
                let out = if env_defs.is_empty() {
                    push_in_scope(
                        def.plan.take(),
                        &definitions,
                        ctx,
                        PushArgs {
                            allow_inverse: cte_inv,
                            need_props: true,
                            known_child_nodes: None,
                            hint: def_hint,
                            scope_id: def_scope_id,
                            env,
                        },
                    )?
                } else {
                    let def_env = CteEnv::push_defs(env, env_defs.clone());
                    push_in_scope(
                        def.plan.take(),
                        &definitions,
                        ctx,
                        PushArgs {
                            allow_inverse: cte_inv,
                            need_props: true,
                            known_child_nodes: None,
                            hint: def_hint,
                            scope_id: def_scope_id,
                            env: &def_env,
                        },
                    )?
                };
                safe &= out.safe;
                struct_safe_all &= out.struct_safe;
                def.plan = out.plan.data;
                changed |= out.plan.transformed;
                let def_new_id = out.out_id.unwrap_or_else(|| ctx.memo.intern(&def.plan));
                cur_scope_id =
                    ctx.memo
                        .extend_scope(cur_scope_id, def.id, def_new_id, def_scope_id);
                env_defs.push((def.id, def_new_id, def_scope_id, &def.plan));
                states.push(cte::Definition {
                    id: def_new_id,
                    scope: def_scope_id,
                    allow_inverse: cte_inv,
                });
                definitions.insert(def.id, &def.plan);
                let mut props = Arc::unwrap_or_clone(out.props.expect("producer facts"));
                props.infallible |= out.safe;
                if out.struct_safe {
                    ctx.structural_scope
                        .insert(def.id, props.schema.clone().expect("producer schema"));
                }
                ctx.scope.insert(def.id, props);
            }
            ctx.analysis.forget_with_ctes(with_ptr);
            ctx.analysis.forget_node(body.as_ref());
            let body_orig_id = orig_child_ids.as_ref().map(|(_, body)| *body);
            let body_hint = body_orig_id.map_or(NodeMemoHint::None, NodeMemoHint::Exact);
            let body_env = if env_defs.is_empty() {
                None
            } else {
                Some(CteEnv::push_defs(env, env_defs))
            };
            let body_out = push_in_scope(
                body.take(),
                &definitions,
                ctx,
                PushArgs {
                    allow_inverse,
                    need_props,
                    known_child_nodes,
                    hint: body_hint,
                    scope_id: cur_scope_id,
                    env: body_env.as_ref().unwrap_or(env),
                },
            )?;
            **body = body_out.plan.data;
            drop(body_env);
            let restricted = cte::restrict_definitions(
                ctes,
                &mut states,
                (body, body_out.out_id),
                enclosing,
                ctx,
                env,
            )?;
            new_cids.extend(states.iter().map(|s| s.id));
            if let Some(bid) = body_out.out_id {
                new_cids.push(bid);
            } else {
                all_cids = false;
            }
            let total_safe = safe && body_out.safe;
            let total_struct_safe = struct_safe_all && body_out.struct_safe;
            let body_props = body_out.props.map(|mut p| {
                if p.infallible && !total_safe {
                    Arc::make_mut(&mut p).infallible = false;
                }
                p
            });
            Ok((
                changed || body_out.plan.transformed || restricted,
                total_safe,
                total_struct_safe,
                body_props,
                all_cids.then_some(new_cids),
            ))
        })();
        restore_scope(ctx.scope, undo);
        restore_scope(ctx.structural_scope, struct_undo);
        let (transformed, safe, struct_safe, props, new_cids) = outcome?;
        let out_id = if !transformed {
            if known_child_nodes.is_none()
                && let Some(id) = orig_id
            {
                ctx.memo
                    .set_bool_fact(id, scope_id, crate::MemoFactTag::Infallible as u8, safe);
                ctx.memo.set_bool_fact(
                    id,
                    scope_id,
                    crate::MemoFactTag::StructInfallible as u8,
                    struct_safe,
                );
                ctx.memo.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
            }
            orig_id
        } else {
            new_cids.map(|cids| ctx.memo.intern_with_children(&plan, &cids))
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
    let (mut result, mut child_known, child_hints) = push_node(plan, definitions, ctx, args)?;
    if matches!(&result.data, LogicalPlan::WithCtes { .. }) {
        let next_hint = if !result.transformed {
            hint
        } else {
            NodeMemoHint::None
        };
        let mut inner = push_in_scope(
            result.data,
            definitions,
            ctx,
            PushArgs {
                known_child_nodes: child_known,
                hint: next_hint,
                ..args
            },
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
                ctx.analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        known_child_nodes: None,
                        hint: right_hint,
                        ..args
                    },
                )?;
                ctx.analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        allow_inverse: allow_inverse && r_out.safe,
                        known_child_nodes: None,
                        hint: left_hint,
                        ..args
                    },
                )?;
                (l_out, r_out)
            }
            goose_ir::JoinKind::Regular(JoinType::Right) => {
                ctx.analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        known_child_nodes: None,
                        hint: left_hint,
                        ..args
                    },
                )?;
                ctx.analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        allow_inverse: allow_inverse && l_out.safe,
                        known_child_nodes: None,
                        hint: right_hint,
                        ..args
                    },
                )?;
                (l_out, r_out)
            }
            _ => {
                let l_safe_pre = if !allow_inverse {
                    false
                } else if let NodeMemoHint::Exact(lid) = left_hint {
                    plan_is_infallible_memo(left, lid, scope_id, env, ctx.memo)
                } else {
                    ctx.analysis.is_safe_plan(left, ctx.scope)
                };
                let r_safe_pre = if !allow_inverse {
                    false
                } else if let NodeMemoHint::Exact(rid) = right_hint {
                    plan_is_infallible_memo(right, rid, scope_id, env, ctx.memo)
                } else {
                    ctx.analysis.is_safe_plan(right, ctx.scope)
                };
                ctx.analysis.forget_node(left.as_ref());
                let l_out = push_in_scope(
                    left.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        allow_inverse: allow_inverse && r_safe_pre,
                        known_child_nodes: None,
                        hint: left_hint,
                        ..args
                    },
                )?;
                ctx.analysis.forget_node(right.as_ref());
                let r_out = push_in_scope(
                    right.take(),
                    definitions,
                    ctx,
                    PushArgs {
                        allow_inverse: allow_inverse && l_safe_pre,
                        known_child_nodes: None,
                        hint: right_hint,
                        ..args
                    },
                )?;
                (l_out, r_out)
            }
        };
        **left = l_out.plan.data;
        **right = r_out.plan.data;
        result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
        let child_schemas = match (l_out.out_id, r_out.out_id) {
            (Some(lid), Some(rid)) => Some([ctx.memo.schema_of(lid), ctx.memo.schema_of(rid)]),
            _ => None,
        };
        let safe = l_out.safe
            && r_out.safe
            && match &child_schemas {
                Some(cs) => node_is_infallible_with_schemas(&result.data, ctx.scope, cs),
                None => node_is_infallible(&result.data, ctx.scope),
            };
        let struct_safe = l_out.struct_safe
            && r_out.struct_safe
            && match &child_schemas {
                Some(cs) => node_is_structurally_infallible_with_schemas(
                    &result.data,
                    ctx.structural_scope,
                    cs,
                ),
                None => node_is_structurally_infallible(&result.data, ctx.structural_scope),
            };
        let props = need_props.then(|| {
            Arc::new(LogicalProperties::from_shared(
                &result.data,
                &[
                    l_out.props.expect("left facts"),
                    r_out.props.expect("right facts"),
                ],
            ))
        });
        let out_id = if !result.transformed {
            if known_child_nodes.is_none()
                && let Some(id) = orig_id
            {
                ctx.memo
                    .set_bool_fact(id, scope_id, crate::MemoFactTag::Infallible as u8, safe);
                ctx.memo.set_bool_fact(
                    id,
                    scope_id,
                    crate::MemoFactTag::StructInfallible as u8,
                    struct_safe,
                );
                ctx.memo.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
            }
            orig_id
        } else if let (Some(lid), Some(rid)) = (l_out.out_id, r_out.out_id) {
            Some(ctx.memo.intern_with_children(&result.data, &[lid, rid]))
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
    if matches!(result.data, LogicalPlan::WithCtes { .. }) {
        let mut out = push_in_scope(
            result.data,
            definitions,
            ctx,
            PushArgs {
                known_child_nodes: None,
                hint: NodeMemoHint::None,
                ..args
            },
        )?;
        out.plan.transformed |= result.transformed;
        return Ok(out);
    }
    for child in result.data.children() {
        ctx.analysis.forget_node(child);
    }
    let mut all_safe = true;
    let mut all_struct_safe = true;
    let mut child_props = Vec::new();
    let mut child_idx = 0usize;
    let mut new_cids: Vec<PlanId> = Vec::with_capacity(child_hints.len());
    let mut all_cids = true;
    let mut children = goose_ir::map_plan_children(result.data, |p| {
        let next_known = child_known.take();
        let chint = child_hints
            .get(child_idx)
            .copied()
            .unwrap_or(NodeMemoHint::None);
        child_idx += 1;
        let out = push_in_scope(
            p,
            definitions,
            ctx,
            PushArgs {
                known_child_nodes: next_known,
                hint: chint,
                ..args
            },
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
    let child_schemas = (all_cids && !new_cids.is_empty()).then(|| {
        new_cids
            .iter()
            .map(|&cid| ctx.memo.schema_of(cid))
            .collect::<Vec<_>>()
    });
    let safe = all_safe
        && match &child_schemas {
            Some(cs) => node_is_infallible_with_schemas(&children.data, ctx.scope, cs),
            None => node_is_infallible(&children.data, ctx.scope),
        };
    let struct_safe = all_struct_safe
        && match &child_schemas {
            Some(cs) => node_is_structurally_infallible_with_schemas(
                &children.data,
                ctx.structural_scope,
                cs,
            ),
            None => node_is_structurally_infallible(&children.data, ctx.structural_scope),
        };
    let props =
        need_props.then(|| Arc::new(derive_node_props(&children.data, ctx.scope, &child_props)));
    let out_id = if !children.transformed {
        if known_child_nodes.is_none()
            && let Some(id) = orig_id
        {
            ctx.memo
                .set_bool_fact(id, scope_id, crate::MemoFactTag::Infallible as u8, safe);
            ctx.memo.set_bool_fact(
                id,
                scope_id,
                crate::MemoFactTag::StructInfallible as u8,
                struct_safe,
            );
            ctx.memo.mark_stats_subtree_fixed(id, scope_id, subtree_tag);
        }
        orig_id
    } else if all_cids {
        Some(ctx.memo.intern_with_children(&children.data, &new_cids))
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
        let in_l = ls.fields.iter().any(|f| f.id == *id);
        let in_r = rs.fields.iter().any(|f| f.id == *id);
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

fn push_node(
    mut node: LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    ctx: &mut PushCtx<'_>,
    args: PushArgs<'_>,
) -> Result<PushdownStep, IrError> {
    let PushArgs {
        allow_inverse,
        known_child_nodes,
        hint,
        scope_id,
        env,
        ..
    } = args;
    let orig_id = match hint {
        NodeMemoHint::Exact(id) => Some(id),
        _ => None,
    };
    let default_hints = |m: &PlanMemo| -> Vec<NodeMemoHint> {
        match hint {
            NodeMemoHint::Exact(id) => m
                .child_ids_of(id)
                .iter()
                .copied()
                .map(NodeMemoHint::Exact)
                .collect(),
            NodeMemoHint::FilterInput(iid) => vec![NodeMemoHint::Exact(iid)],
            NodeMemoHint::None => Vec::new(),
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
            let cids = orig_id.map(|id| ctx.memo.child_ids_of(id).to_vec());
            let ls_arc = cids.as_ref().map(|ids| ctx.memo.schema_of(ids[0]));
            let rs_arc = cids.as_ref().map(|ids| ctx.memo.schema_of(ids[1]));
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
                let terms = split_conjunction_ref(p);
                let mut updated: Vec<Expr> = Vec::new();
                for (idx, c) in terms.iter().copied().enumerate() {
                    if let Some(separated) = offset::separate_additive_equality(
                        c,
                        left,
                        right,
                        &columns,
                        definitions,
                        ctx.stats,
                        &mut ctx.analysis.bounds,
                    ) {
                        if !normalized {
                            updated.reserve(terms.len());
                            updated.extend(terms[..idx].iter().copied().cloned());
                            normalized = true;
                        }
                        updated.push(separated);
                    } else if normalized {
                        updated.push(c.clone());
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
                    let hints = default_hints(ctx.memo);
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
                    expr_is_structurally_infallible(p)
                }
            {
                drop((ls, rs));
                let hints = default_hints(ctx.memo);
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
                if let Some(cids) = &cids {
                    let lsafe = plan_is_infallible_memo(left, cids[0], scope_id, env, ctx.memo);
                    let rsafe = plan_is_infallible_memo(right, cids[1], scope_id, env, ctx.memo);
                    join_exprs_safe(&ls, &rs, condition.as_ref()) && lsafe && rsafe
                } else {
                    join_exprs_safe(&ls, &rs, condition.as_ref())
                        && ctx.analysis.is_safe_plan(left, ctx.scope)
                        && ctx.analysis.is_safe_plan(right, ctx.scope)
                }
            } else {
                let (on, _) =
                    goose_ir::split_join_condition_with(condition.as_ref(), &ls, &rs, |_| true);
                let on_ok = on.iter().all(|(l, r)| {
                    l.is_infallible() && r.is_infallible() && l.get_type() == r.get_type()
                });
                if !on_ok {
                    false
                } else if let Some(cids) = &cids {
                    plan_is_structurally_infallible_memo(left, cids[0], scope_id, env, ctx.memo)
                        && plan_is_structurally_infallible_memo(
                            right, cids[1], scope_id, env, ctx.memo,
                        )
                } else {
                    plan_is_structurally_infallible(left, ctx.structural_scope)
                        && plan_is_structurally_infallible(right, ctx.structural_scope)
                }
            };
            if !eligible {
                drop((ls, rs));
                let hints = default_hints(ctx.memo);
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
            // push_child_filter_tracked wraps the entire child, even
            // when that child is itself a filter.
            let lc = push_child_filter_tracked(left, l, ctx.analysis);
            let rc = push_child_filter_tracked(right, r, ctx.analysis);
            let changed = normalized | lc | rc;
            let child_hints = if let Some(ids) = cids {
                let lh = if !lc {
                    NodeMemoHint::Exact(ids[0])
                } else if matches!(left.as_ref(), LogicalPlan::Filter { .. }) {
                    NodeMemoHint::FilterInput(ids[0])
                } else {
                    NodeMemoHint::None
                };
                let rh = if !rc {
                    NodeMemoHint::Exact(ids[1])
                } else if matches!(right.as_ref(), LogicalPlan::Filter { .. }) {
                    NodeMemoHint::FilterInput(ids[1])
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
            let input_id = match hint {
                NodeMemoHint::Exact(id) => Some(ctx.memo.child_ids_of(id)[0]),
                NodeMemoHint::FilterInput(iid) => Some(iid),
                NodeMemoHint::None => None,
            };
            let mut saved_children: Vec<(usize, PlanId)> = Vec::new();
            if let Some(iid) = input_id
                && !matches!(input.as_ref(), LogicalPlan::WithCtes { .. })
            {
                let gids: Vec<PlanId> = ctx.memo.child_ids_of(iid).to_vec();
                saved_children.reserve(gids.len());
                for (child, gid) in input.children().into_iter().zip(gids) {
                    let safe = plan_is_infallible_memo(child, gid, scope_id, env, ctx.memo);
                    ctx.analysis.set_node_safe(child, safe);
                    saved_children.push((child as *const LogicalPlan as usize, gid));
                }
            }
            let input_schema_arc = input_id.map(|iid| ctx.memo.schema_of(iid));
            let norm = match &input_schema_arc {
                Some(s) => normalize_predicate(predicate.take(), s)?,
                None => normalize_predicate(predicate.take(), &input.schema_ref())?,
            };
            ctx.analysis.forget_node(input.as_ref());
            let mut filter_ctx = FilterPushCtx {
                scope: ctx.scope,
                definitions,
                analysis: ctx.analysis,
                allow_inverse,
                stats: ctx.stats,
            };
            let (mut result, next_known) =
                push_filter_through(input.take(), norm.data, &mut filter_ctx, known_child_nodes)?;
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
                        if let Some(&(_, gid)) = saved_children.iter().find(|&&(p, _)| p == ptr) {
                            if !matches!(c, LogicalPlan::TableScan(_))
                                && ctx.analysis.has_node_safe(c)
                            {
                                NodeMemoHint::Exact(gid)
                            } else if let LogicalPlan::Filter { input: cin, .. } = c
                                && ctx.analysis.has_node_safe(cin)
                            {
                                NodeMemoHint::FilterInput(gid)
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
            let hints = default_hints(ctx.memo);
            Ok((Transformed::no(node), None, hints))
        }
    }
}

#[cfg(feature = "test-utils")]
pub(crate) use cte::MAX_CTE_PREDICATE_NODES;
#[cfg(feature = "test-utils")]
pub(crate) use cte::expr_node_count;
pub(crate) use factor::factor_common_conjuncts;
pub(crate) use factor::factor_predicate;
use implied::legacy_join_side;
pub(crate) use implied::push_implied;
#[cfg(feature = "test-utils")]
pub(crate) use push::is_cross_side_in_join;
use push::push_filter_through;
pub(crate) use safety::MAX_PROJECTED_PREDICATE_BYTES;
pub(crate) use safety::MAX_SUBSTITUTED_PREDICATE_NODES;
#[cfg(feature = "test-utils")]
pub(crate) use safety::existing_filter_nodes;
pub(crate) use safety::expr_is_total_for_filter;
use safety::legacy_key_sets;
pub(crate) use safety::normalize_predicate;
#[cfg(feature = "test-utils")]
pub(crate) use safety::partition_filter;
pub(crate) use safety::predicate_bytes;
pub(crate) use safety::project_siblings_infallible;
#[cfg(feature = "test-utils")]
pub(crate) use safety::respects_value_equality;
pub(crate) use safety::schema_has_unique_legacy_keys;
#[cfg(feature = "test-utils")]
pub(crate) use safety::unnest_arg_is_safe_array;

pub(crate) mod types {
    use std::borrow::Cow;
    use std::cell::OnceCell;
    use std::collections::HashMap;
    use std::collections::HashSet;

    use goose_ir::ColumnId;
    use goose_ir::Expr;
    use goose_ir::Schema;
    use goose_ir::memo::FastMap;

    use crate::support::bindings::ExprKey;

    #[derive(Default)]
    pub struct PartitionKeys {
        pub(crate) columns: HashMap<usize, HashSet<ColumnId>>,
        pub(crate) shapes: HashSet<(std::mem::Discriminant<Expr>, usize)>,
        pub(crate) expressions: HashSet<ExprKey>,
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
        pub(crate) left_schema: Cow<'a, Schema>,
        pub(crate) right_schema: Cow<'a, Schema>,
        pub(crate) merged: OnceCell<Schema>,
        pub(crate) fast_ids: Option<FastMap<ColumnId, usize>>,
        pub(crate) output: Option<(&'a Schema, usize)>,
    }
}
pub(crate) use types::JoinColumns;
pub(crate) use types::JoinSide;
pub(crate) use types::PartitionKeys;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_CTE_COLLECT_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_DEDUP_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_REBOUND_COLUMNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_SITE_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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
