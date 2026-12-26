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
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;

use super::DirectConsts;
use super::Enforced;
use super::EnforcedState;
use super::ScopeLayer;
use super::ScopeLog;
use super::classes::Facts;
use super::classes::VariantFacts;
use super::classes::derive_variant_facts;
use super::classes::literal_comparison;
use super::classes::predicate_may_have_col_edge;
use super::classes::transfer_indexed;
use super::compact;
use super::constants::ChildOutputs;
use super::constants::KeyBoundFlags;
use super::constants::apply_constant_rewrites;
use super::constants::derive_direct_if_needed;
use super::constants::derive_post_rewrite_direct;
use super::constants::drop_redundant_const_join_keys;
use super::constants::propagate_key_bounds;
use super::enforced::EnforcedFacts;
use super::enforced::PropArena;
use super::enforced::PropView;
use super::enforced::PropagateOut;
use super::enforced::derive_enforced_state;
use super::enforced::in_region;
use super::enforced::is_boundary_node;
use super::tighten_known;
use crate::algebra::CteBlockAnalysis;
use crate::algebra::Scope;
use crate::algebra::derive_node_props_with_output_schema;
use crate::algebra::node_is_infallible_with_schemas;
use crate::algebra::plan_is_infallible_memo;
use crate::algebra::restore_scope;
use crate::support::bindings::ExprKey;

#[derive(Clone, Copy)]
pub(super) struct PropagateFlags {
    pub(super) defer: bool,
    pub(super) keep_cache: bool,
    pub(super) allow_ineq: bool,
    pub(super) need_region_facts: bool,
    pub(super) need_props: bool,
}

pub(super) struct RewriteCtx<'a> {
    scope: &'a mut Scope,
    scope_layer: Option<&'a ScopeLayer>,
    safe: bool,
    allow_ineq: bool,
    inputs: &'a [bool],
    props: Option<&'a LogicalProperties>,
    child_props: &'a mut [LogicalProperties],
    view: PropView<'a>,
}

fn derive_rewritten_props(
    rewritten: &LogicalPlan,
    orig_props: LogicalProperties,
    orig_schema: &Schema,
    scope: &mut Scope,
) -> LogicalProperties {
    match rewritten {
        LogicalPlan::Values { rows, .. } if rows.is_empty() => {
            LogicalProperties::from_children(rewritten, vec![])
        }
        LogicalPlan::Filter { .. } => LogicalProperties::from_children_with_schemas(
            rewritten,
            vec![orig_props],
            &[orig_schema],
        ),
        _ => LogicalProperties::in_scope_mut(rewritten, scope),
    }
}

fn derive_post_rewrite_enforced(
    rewritten: &LogicalPlan,
    transformed: bool,
    child_enforced: Vec<EnforcedFacts>,
    child_schemas: &[Arc<Schema>],
    node_schema: &Arc<Schema>,
    defer: bool,
) -> EnforcedFacts {
    if transformed {
        if let LogicalPlan::Filter { input, .. } = rewritten {
            let base =
                derive_enforced_state(input, child_enforced, child_schemas, node_schema, defer);
            derive_enforced_state(
                rewritten,
                vec![base],
                std::slice::from_ref(node_schema),
                node_schema,
                defer,
            )
        } else {
            EnforcedFacts::default()
        }
    } else {
        derive_enforced_state(rewritten, child_enforced, child_schemas, node_schema, defer)
    }
}

pub(super) struct PropagateCtx<'a, F> {
    pub(super) scope: &'a mut Scope,
    pub(super) analysis: &'a CteBlockAnalysis,
    pub(super) arena: &'a mut PropArena,
    pub(super) memo: &'a mut PlanMemo,
    pub(super) rewrite: &'a mut F,
}

#[derive(Clone, Copy)]
struct PropCacheTarget {
    id: Option<PlanId>,
    scope: ScopeId,
    transformed: bool,
    store_if_absent: bool,
}

impl PropCacheTarget {
    const fn new(id: Option<PlanId>, scope: ScopeId, transformed: bool) -> Self {
        Self {
            id,
            scope,
            transformed,
            store_if_absent: true,
        }
    }

    const fn read_only(id: Option<PlanId>, scope: ScopeId, transformed: bool) -> Self {
        Self {
            id,
            scope,
            transformed,
            store_if_absent: false,
        }
    }
}

impl<F> PropagateCtx<'_, F>
where
    F: FnMut(LogicalPlan, RewriteCtx<'_>) -> Result<Transformed<LogicalPlan>, goose_ir::IrError>,
{
    fn derive_or_cache_props(
        &mut self,
        plan: &LogicalPlan,
        child_props: Vec<LogicalProperties>,
        child_schemas: &[Arc<Schema>],
        cache: PropCacheTarget,
    ) -> LogicalProperties {
        if !cache.transformed
            && let Some(id) = cache.id
            && let Some(cached) = self.memo.cached_properties(id, cache.scope)
        {
            return (*cached).clone();
        }
        let out_schema = (!cache.transformed)
            .then(|| cache.id.map(|id| self.memo.schema_of(id)))
            .flatten();
        let derived = derive_node_props_with_output_schema(
            plan,
            self.scope,
            child_props,
            child_schemas,
            out_schema,
        );
        if cache.store_if_absent
            && !cache.transformed
            && let Some(id) = cache.id
            && !self
                .memo
                .features_of(id)
                .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            self.memo
                .cache_properties_if_absent(id, cache.scope, &derived);
        }
        derived
    }

    fn mark_equiv_fixed(&mut self, orig_id: Option<PlanId>, scope_id: ScopeId, safe: bool) {
        if let Some(id) = orig_id {
            self.memo
                .set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, safe);
            self.memo
                .mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
    }

    #[stacksafe::stacksafe]
    pub(super) fn propagate(
        &mut self,
        mut plan: LogicalPlan,
        scope_layer: Option<&Rc<ScopeLayer>>,
        flags: PropagateFlags,
        orig_id: Option<PlanId>,
        scope_id: ScopeId,
        env: &CteEnv<'_>,
    ) -> Result<PropagateOut, goose_ir::IrError> {
        if flags.allow_ineq
            && !flags.defer
            && !flags.keep_cache
            && !flags.need_region_facts
            && let Some(id) = orig_id
            && self
                .memo
                .is_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV)
            && let Some(safe) = self
                .memo
                .get_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV)
        {
            let (props, schema) = if flags.need_props {
                let mut props = (*self.memo.properties_with_env(&plan, id, scope_id, env)).clone();
                if matches!(&plan, LogicalPlan::WithCtes { .. }) {
                    props.infallible &= safe;
                }
                let schema = props
                    .schema
                    .clone()
                    .unwrap_or_else(|| self.memo.schema_of(id));
                (props, schema)
            } else {
                (LogicalProperties::default(), self.memo.schema_of(id))
            };
            return Ok(PropagateOut {
                plan: Transformed::no(plan),
                safe,
                props,
                schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced: EnforcedFacts::default(),
                direct_consts: DirectConsts::new(),
            });
        }
        if let LogicalPlan::TableScan(spec) = &plan {
            let self_needs_region = flags.need_region_facts || flags.keep_cache;
            let self_needs_props = flags.need_props || flags.keep_cache;
            let safe =
                spec.filters.is_empty() || node_is_infallible_with_schemas(&plan, self.scope, &[]);
            let (node_props, node_schema) = if !self_needs_props {
                let schema = orig_id
                    .map(|id| self.memo.schema_of(id))
                    .unwrap_or_else(|| Arc::new(plan.schema()));
                (LogicalProperties::default(), schema)
            } else {
                let props = self.derive_or_cache_props(
                    &plan,
                    Vec::new(),
                    &[],
                    PropCacheTarget::new(orig_id, scope_id, false),
                );
                let schema = props.schema.clone().expect("derived schema");
                (props, schema)
            };
            let enforced = if self_needs_region && !spec.filters.is_empty() {
                derive_enforced_state(&plan, Vec::new(), &[], &node_schema, false)
            } else {
                EnforcedFacts::default()
            };
            let direct_consts = if !flags.allow_ineq && !spec.filters.is_empty() {
                derive_direct_if_needed(&plan, Vec::new(), false)
            } else {
                DirectConsts::new()
            };
            let variant_facts = if self_needs_region && !spec.filters.is_empty() {
                derive_variant_facts(&plan, Vec::new(), &[])
            } else {
                VariantFacts::default()
            };
            if flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                plan: Transformed::no(plan),
                safe,
                props: node_props,
                schema: node_schema,
                cache_id: None,
                variant_facts,
                cte_scope: None,
                enforced,
                direct_consts,
            });
        }
        let mark = self.arena.entries.len();
        if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
            let orig_child_ids =
                orig_id.map(|id| crate::support::bindings::cte_children(self.memo, id, ctes, body));
            let with_ptr = ctes.as_ptr() as usize;
            let layer_map = Rc::new(std::cell::RefCell::new(ScopeLog::with_capacity(ctes.len())));
            let mut step = 0usize;
            let mut undo = Vec::with_capacity(ctes.len());
            let outcome = (|| -> Result<_, goose_ir::IrError> {
                let mut changed = false;
                let mut safe = true;
                let num_ctes = ctes.len();
                let mut cur_scope_id = scope_id;
                let mut env_defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                    Vec::with_capacity(num_ctes);
                for (idx, def) in ctes.iter_mut().enumerate() {
                    let prev = self.scope.remove(&def.id);
                    undo.push((def.id, prev));
                    let cur_layer = if idx == 0 && scope_layer.is_none() {
                        None
                    } else {
                        layer_map
                            .borrow_mut()
                            .entry(def.id)
                            .or_default()
                            .push((step, None));
                        step += 1;
                        Some(Rc::new(ScopeLayer {
                            parent: scope_layer.map(Rc::clone),
                            map: Rc::clone(&layer_map),
                            limit: step,
                            def_count: idx,
                        }))
                    };
                    let cte_ineq = flags.allow_ineq && !self.analysis.is_blocked(with_ptr, def.id);
                    let def_scope_id = self.memo.mask_scope(cur_scope_id, def.id);
                    let def_orig_id = orig_child_ids.as_ref().map(|(ids, _)| ids[idx]);
                    let def_flags = PropagateFlags {
                        defer: false,
                        keep_cache: false,
                        allow_ineq: cte_ineq,
                        need_region_facts: false,
                        need_props: true,
                    };
                    let out = if env_defs.is_empty() {
                        self.propagate(
                            def.plan.take(),
                            cur_layer.as_ref(),
                            def_flags,
                            def_orig_id,
                            def_scope_id,
                            env,
                        )?
                    } else {
                        let def_env = CteEnv::push_defs(env, env_defs.clone());
                        self.propagate(
                            def.plan.take(),
                            cur_layer.as_ref(),
                            def_flags,
                            def_orig_id,
                            def_scope_id,
                            &def_env,
                        )?
                    };
                    safe &= out.safe;
                    def.plan = out.plan.data;
                    changed |= out.plan.transformed;
                    let def_new_id = if !out.plan.transformed
                        && let Some(id0) = def_orig_id
                    {
                        id0
                    } else {
                        self.memo.intern(&def.plan)
                    };
                    cur_scope_id =
                        self.memo
                            .extend_scope(cur_scope_id, def.id, def_new_id, def_scope_id);
                    env_defs.push((def.id, def_new_id, def_scope_id, &def.plan));
                    let mut def_props = out.props;
                    def_props.infallible |= out.safe;
                    layer_map
                        .borrow_mut()
                        .entry(def.id)
                        .or_default()
                        .push((step, Some(Rc::new(def_props.clone()))));
                    step += 1;
                    self.scope.insert(def.id, def_props);
                }
                let layer = Rc::new(ScopeLayer {
                    parent: scope_layer.map(Rc::clone),
                    map: Rc::clone(&layer_map),
                    limit: step,
                    def_count: num_ctes,
                });
                let body_orig_id = orig_child_ids.as_ref().map(|(_, body)| *body);
                let body_env = if env_defs.is_empty() {
                    None
                } else {
                    Some(CteEnv::push_defs(env, env_defs))
                };
                let body_out = self.propagate(
                    body.take(),
                    Some(&layer),
                    PropagateFlags {
                        defer: false,
                        keep_cache: false,
                        allow_ineq: flags.allow_ineq,
                        need_region_facts: flags.need_region_facts || flags.keep_cache,
                        need_props: flags.need_props || flags.keep_cache,
                    },
                    body_orig_id,
                    cur_scope_id,
                    body_env.as_ref().unwrap_or(env),
                )?;
                **body = body_out.plan.data;
                let mut body_props = body_out.props;
                body_props.infallible &= safe;
                let cte_scope =
                    (flags.need_region_facts || flags.keep_cache).then(|| Rc::clone(&layer));
                let body_schema = body_out.schema;
                let body_enforced = body_out.enforced;
                self.arena.truncate(mark);
                let cache_id = flags.keep_cache.then(|| {
                    self.arena.push_full(
                        Some(Rc::new(body_props.clone())),
                        cte_scope.clone(),
                        None,
                        body_enforced.clone(),
                        Vec::new(),
                    )
                });
                Ok((
                    changed || body_out.plan.transformed,
                    safe && body_out.safe,
                    body_props,
                    body_schema,
                    cache_id,
                    cte_scope,
                    body_enforced,
                    body_out.direct_consts,
                ))
            })();
            restore_scope(self.scope, undo);
            let (transformed, safe, props, schema, cache_id, cte_scope, enforced, direct_consts) =
                outcome?;
            if !transformed && flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                plan: Transformed {
                    data: plan,
                    transformed,
                },
                safe,
                props,
                schema,
                cache_id,
                variant_facts: VariantFacts::default(),
                cte_scope,
                enforced,
                direct_consts,
            });
        }
        // Evaluate the non-preserved side of outer/semi/anti/ASOF joins first so its bottom-up
        // infallibility and LogicalProperties feed `propagate_key_bounds` in O(N) total time.
        enum NonInnerJoinOrder {
            RightFirst,
            LeftFirst,
            FullPreCheck,
        }
        let non_inner_order = match &plan {
            LogicalPlan::Join {
                kind:
                    goose_ir::JoinKind::Regular(
                        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
                    )
                    | goose_ir::JoinKind::Asof(_),
                ..
            } => Some(NonInnerJoinOrder::RightFirst),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Right),
                ..
            } => Some(NonInnerJoinOrder::LeftFirst),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Full),
                ..
            } => Some(NonInnerJoinOrder::FullPreCheck),
            _ => None,
        };
        if let Some(order) = non_inner_order
            && let LogicalPlan::Join { left, right, .. } = &mut plan
        {
            let orig_child_ids = orig_id.map(|id| self.memo.child_ids_of(id).to_vec());
            let left_orig = orig_child_ids.as_ref().map(|ids| ids[0]);
            let right_orig = orig_child_ids.as_ref().map(|ids| ids[1]);
            let child_flags = |allow_ineq| PropagateFlags {
                defer: false,
                keep_cache: false,
                allow_ineq,
                need_region_facts: false,
                need_props: true,
            };
            let (l_out, r_out, run_rewrite) = match order {
                NonInnerJoinOrder::RightFirst => {
                    let r_out = self.propagate(
                        right.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq),
                        right_orig,
                        scope_id,
                        env,
                    )?;
                    let l_out = self.propagate(
                        left.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq && r_out.safe),
                        left_orig,
                        scope_id,
                        env,
                    )?;
                    (l_out, r_out, true)
                }
                NonInnerJoinOrder::LeftFirst => {
                    let l_out = self.propagate(
                        left.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq),
                        left_orig,
                        scope_id,
                        env,
                    )?;
                    let r_out = self.propagate(
                        right.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq && l_out.safe),
                        right_orig,
                        scope_id,
                        env,
                    )?;
                    (l_out, r_out, true)
                }
                NonInnerJoinOrder::FullPreCheck => {
                    let l_safe_pre = if !flags.allow_ineq {
                        false
                    } else {
                        let lid = left_orig.unwrap_or_else(|| self.memo.intern(left));
                        plan_is_infallible_memo(left, lid, scope_id, env, self.memo)
                    };
                    let r_safe_pre = if !flags.allow_ineq {
                        false
                    } else {
                        let rid = right_orig.unwrap_or_else(|| self.memo.intern(right));
                        plan_is_infallible_memo(right, rid, scope_id, env, self.memo)
                    };
                    let l_out = self.propagate(
                        left.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq && r_safe_pre),
                        left_orig,
                        scope_id,
                        env,
                    )?;
                    let r_out = self.propagate(
                        right.take(),
                        scope_layer,
                        child_flags(flags.allow_ineq && l_safe_pre),
                        right_orig,
                        scope_id,
                        env,
                    )?;
                    (l_out, r_out, false)
                }
            };
            **left = l_out.plan.data;
            **right = r_out.plan.data;
            let safe = l_out.safe
                && r_out.safe
                && node_is_infallible_with_schemas(
                    &plan,
                    self.scope,
                    &[Arc::clone(&l_out.schema), Arc::clone(&r_out.schema)],
                );
            let mut child_props = vec![l_out.props, r_out.props];
            let mut result = if run_rewrite {
                (self.rewrite)(
                    plan,
                    RewriteCtx {
                        scope: self.scope,
                        scope_layer: scope_layer.map(Rc::as_ref),
                        safe,
                        allow_ineq: flags.allow_ineq,
                        inputs: &[l_out.safe, r_out.safe],
                        props: None,
                        child_props: &mut child_props,
                        view: PropView::empty(self.arena),
                    },
                )?
            } else {
                Transformed::no(plan)
            };
            if drop_redundant_const_join_keys(
                &mut result.data,
                &l_out.schema,
                &r_out.schema,
                &child_props[0].constants,
                &child_props[1].constants,
            ) {
                result.transformed = true;
            }
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            let (props, schema) = if !flags.need_props && !flags.keep_cache {
                let schema = if !result.transformed
                    && let Some(id) = orig_id
                {
                    self.memo.schema_of(id)
                } else {
                    Arc::new(result.data.schema())
                };
                (LogicalProperties::default(), schema)
            } else {
                let props = self.derive_or_cache_props(
                    &result.data,
                    child_props,
                    &[l_out.schema, r_out.schema],
                    PropCacheTarget::new(orig_id, scope_id, result.transformed),
                );
                let schema = props.schema.clone().expect("derived schema");
                (props, schema)
            };
            let direct_consts = derive_direct_if_needed(
                &result.data,
                vec![l_out.direct_consts, r_out.direct_consts],
                flags.allow_ineq,
            );
            self.arena.truncate(mark);
            if !result.transformed && flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                plan: result,
                safe,
                props,
                schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced: EnforcedFacts::default(),
                direct_consts,
            });
        }
        // Collect facts once per connected region, not once for every join prefix.
        let region = in_region(&plan);
        let child_keep_cache = region;
        let self_needs_region = flags.need_region_facts || flags.keep_cache;
        let child_need_region = region
            || (self_needs_region
                && matches!(
                    &plan,
                    LogicalPlan::Project { .. }
                        | LogicalPlan::Sort { .. }
                        | LogicalPlan::Limit { .. }
                        | LogicalPlan::Window { .. }
                        | LogicalPlan::Aggregate { .. }
                        | LogicalPlan::Union { .. }
                        | LogicalPlan::WithCtes { .. }
                ));
        let self_needs_props = flags.need_props || flags.keep_cache;
        let child_need_props = region
            || self_needs_props
            || matches!(
                &plan,
                LogicalPlan::Union { .. }
                    | LogicalPlan::Project { .. }
                    | LogicalPlan::Aggregate { .. }
            );
        let mut orig_child_buf: [Option<PlanId>; 2] = [None; 2];
        let mut orig_child_vec: Vec<PlanId> = Vec::new();
        let orig_child_len = if let Some(id) = orig_id {
            let slice = self.memo.child_ids_of(id);
            if slice.len() <= 2 {
                for (dst, &src) in orig_child_buf.iter_mut().zip(slice) {
                    *dst = Some(src);
                }
            } else {
                orig_child_vec.extend_from_slice(slice);
            }
            slice.len()
        } else {
            0
        };
        let is_union = matches!(&plan, LogicalPlan::Union { .. });
        let collect_region_children = self_needs_region || is_union;
        let collect_direct_children = !flags.allow_ineq
            || is_union
            || matches!(
                &plan,
                LogicalPlan::Project { .. } | LogicalPlan::Aggregate { .. }
            );
        let mut child_out = ChildOutputs::default();
        let mut child_ids = Vec::new();
        let mut child_idx = 0usize;
        let mut children = goose_ir::map_plan_children(plan, |p| {
            let cid = if child_idx < orig_child_len {
                if orig_child_len <= 2 {
                    orig_child_buf[child_idx]
                } else {
                    Some(orig_child_vec[child_idx])
                }
            } else {
                None
            };
            child_idx += 1;
            let out = self.propagate(
                p,
                scope_layer,
                PropagateFlags {
                    defer: region,
                    keep_cache: child_keep_cache,
                    allow_ineq: flags.allow_ineq,
                    need_region_facts: child_need_region,
                    need_props: child_need_props,
                },
                cid,
                scope_id,
                env,
            )?;
            child_out.safes.push(out.safe);
            child_out.props.push(out.props);
            child_out.schemas.push(out.schema);
            child_ids.push(out.cache_id);
            if collect_region_children {
                child_out.variants.push(out.variant_facts);
                child_out.scopes.push(out.cte_scope);
                child_out.enforced.push(out.enforced);
            }
            if collect_direct_children {
                child_out.directs.push(out.direct_consts);
            }
            Ok(out.plan)
        })?;
        let forwarded_scope = if self_needs_region {
            match &children.data {
                LogicalPlan::Project { .. }
                | LogicalPlan::Sort { .. }
                | LogicalPlan::Limit { .. }
                | LogicalPlan::Window { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Filter { .. } => child_out
                    .scopes
                    .first()
                    .and_then(|s| s.as_ref().map(Rc::clone)),
                _ => None,
            }
        } else {
            None
        };
        let safe = child_out.safes.iter().all(|&s| s)
            && (node_is_infallible_with_schemas(&children.data, self.scope, &child_out.schemas)
                || (flags.allow_ineq
                    && matches!(
                        &children.data,
                        LogicalPlan::Project { exprs, .. }
                            if child_out.props.first().is_some_and(|p| {
                                crate::rules::predicate_pushdown::project_siblings_infallible(
                                    exprs,
                                    &child_out.schemas[0],
                                    p,
                                )
                            })
                    )));
        if region && safe && flags.defer {
            if matches!(children.data, LogicalPlan::Join { .. })
                && drop_redundant_const_join_keys(
                    &mut children.data,
                    &child_out.schemas[0],
                    &child_out.schemas[1],
                    &child_out.props[0].constants,
                    &child_out.props[1].constants,
                )
            {
                children.transformed = true;
            }
            let node_props = self.derive_or_cache_props(
                &children.data,
                child_out.props,
                &child_out.schemas,
                PropCacheTarget::new(orig_id, scope_id, children.transformed),
            );
            let node_schema = node_props.schema.clone().expect("derived schema");
            let enforced = if self_needs_region {
                derive_enforced_state(
                    &children.data,
                    child_out.enforced,
                    &child_out.schemas,
                    &node_schema,
                    true,
                )
            } else {
                EnforcedFacts::default()
            };
            let variant_facts = if self_needs_region {
                derive_variant_facts(&children.data, child_out.variants, &child_out.schemas)
            } else {
                VariantFacts::default()
            };
            let direct_consts =
                derive_direct_if_needed(&children.data, child_out.directs, flags.allow_ineq);
            let id = self.arena.push(None, child_ids);
            return Ok(PropagateOut {
                plan: children,
                safe: true,
                props: node_props,
                schema: node_schema,
                cache_id: Some(id),
                variant_facts,
                cte_scope: forwarded_scope,
                enforced,
                direct_consts,
            });
        }
        if region && !safe {
            // Finish safe child regions before considering a fallible filter.
            let first_child_safe = child_out.safes.first().copied().unwrap_or(false);
            let mut flags_iter = child_out.safes.into_iter();
            let mut cprops_iter = child_out.props.into_iter();
            let mut cschemas_iter = child_out.schemas.iter();
            let mut cids_iter = child_ids.into_iter();
            let mut cenforced_iter = child_out.enforced.into_iter();
            let mut cdirects_iter = child_out.directs.into_iter();
            let mut next_props = Vec::new();
            let mut next_ids = Vec::new();
            let mut next_enforced = Vec::new();
            let mut next_directs = Vec::new();
            let mut result = goose_ir::map_plan_children(children.data, |p| {
                let child_safe = flags_iter.next() == Some(true);
                let cprop = cprops_iter.next().unwrap_or_default();
                let cschema = cschemas_iter.next().expect("child schema");
                let cid = cids_iter.next().flatten();
                let cenforced = cenforced_iter.next().unwrap_or_default();
                let cdirect = cdirects_iter.next().unwrap_or_default();
                if child_safe && in_region(&p) {
                    let res = (self.rewrite)(
                        p,
                        RewriteCtx {
                            scope: self.scope,
                            scope_layer: scope_layer.map(Rc::as_ref),
                            safe: true,
                            allow_ineq: flags.allow_ineq,
                            inputs: &[true],
                            props: Some(&cprop),
                            child_props: &mut [],
                            view: PropView::root(self.arena, cid),
                        },
                    )?;
                    if res.transformed {
                        next_props.push(derive_rewritten_props(
                            &res.data, cprop, cschema, self.scope,
                        ));
                        next_ids.push(None);
                        next_enforced.push(if self_needs_region {
                            derive_enforced_state(
                                &res.data,
                                vec![cenforced],
                                std::slice::from_ref(cschema),
                                cschema,
                                true,
                            )
                        } else {
                            EnforcedFacts::default()
                        });
                        next_directs.push(derive_direct_if_needed(
                            &res.data,
                            vec![cdirect],
                            flags.allow_ineq,
                        ));
                    } else {
                        next_props.push(cprop);
                        next_ids.push(cid);
                        next_enforced.push(cenforced);
                        next_directs.push(cdirect);
                    }
                    Ok(res)
                } else {
                    next_props.push(cprop);
                    next_ids.push(cid);
                    next_enforced.push(cenforced);
                    next_directs.push(cdirect);
                    Ok(Transformed::no(p))
                }
            })?;
            result.transformed |= children.transformed;
            if matches!(result.data, LogicalPlan::Join { .. }) {
                if drop_redundant_const_join_keys(
                    &mut result.data,
                    &child_out.schemas[0],
                    &child_out.schemas[1],
                    &next_props[0].constants,
                    &next_props[1].constants,
                ) {
                    result.transformed = true;
                }
                let updated_props = self.derive_or_cache_props(
                    &result.data,
                    next_props,
                    &child_out.schemas,
                    PropCacheTarget::new(orig_id, scope_id, result.transformed),
                );
                let node_schema = updated_props.schema.clone().expect("derived schema");
                self.arena.truncate(mark);
                let enforced = if self_needs_region {
                    derive_enforced_state(
                        &result.data,
                        next_enforced,
                        &child_out.schemas,
                        &node_schema,
                        false,
                    )
                } else {
                    EnforcedFacts::default()
                };
                let direct_consts =
                    derive_direct_if_needed(&result.data, next_directs, flags.allow_ineq);
                if !result.transformed && flags.allow_ineq && !flags.defer {
                    self.mark_equiv_fixed(orig_id, scope_id, false);
                }
                return Ok(PropagateOut {
                    plan: result,
                    safe: false,
                    props: updated_props,
                    schema: node_schema,
                    cache_id: None,
                    variant_facts: VariantFacts::default(),
                    cte_scope: None,
                    enforced,
                    direct_consts,
                });
            }
            let updated_props = self.derive_or_cache_props(
                &result.data,
                next_props,
                &child_out.schemas,
                PropCacheTarget::new(orig_id, scope_id, result.transformed),
            );
            let node_schema = updated_props.schema.clone().expect("derived schema");
            let node_id = self.arena.push(None, next_ids);
            let mut filter = (self.rewrite)(
                result.data,
                RewriteCtx {
                    scope: self.scope,
                    scope_layer: scope_layer.map(Rc::as_ref),
                    safe: false,
                    allow_ineq: flags.allow_ineq,
                    inputs: &[first_child_safe],
                    props: Some(&updated_props),
                    child_props: &mut [],
                    view: PropView::root(self.arena, Some(node_id)),
                },
            )?;
            let filter_transformed = filter.transformed;
            let final_props = if filter_transformed {
                derive_rewritten_props(&filter.data, updated_props, &node_schema, self.scope)
            } else {
                updated_props
            };
            filter.transformed |= result.transformed;
            self.arena.truncate(mark);
            let final_enforced = if self_needs_region {
                derive_post_rewrite_enforced(
                    &filter.data,
                    filter_transformed,
                    next_enforced,
                    &child_out.schemas,
                    &node_schema,
                    false,
                )
            } else {
                EnforcedFacts::default()
            };
            let direct_consts = derive_post_rewrite_direct(
                &filter.data,
                filter_transformed,
                next_directs,
                flags.allow_ineq,
            );
            if !filter.transformed && flags.allow_ineq && !flags.defer {
                self.mark_equiv_fixed(orig_id, scope_id, false);
            }
            return Ok(PropagateOut {
                plan: filter,
                safe: false,
                props: final_props,
                schema: node_schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: forwarded_scope,
                enforced: final_enforced,
                direct_consts,
            });
        }
        if region {
            let join_consts = (matches!(children.data, LogicalPlan::Join { .. })
                && !(child_out.props[0].constants.is_empty()
                    && child_out.props[1].constants.is_empty()))
            .then(|| {
                (
                    child_out.props[0].constants.clone(),
                    child_out.props[1].constants.clone(),
                )
            });
            let node_props = self.derive_or_cache_props(
                &children.data,
                child_out.props,
                &child_out.schemas,
                PropCacheTarget::new(orig_id, scope_id, children.transformed),
            );
            let node_schema = node_props.schema.clone().expect("derived schema");
            let variant_facts = if self_needs_region {
                derive_variant_facts(&children.data, child_out.variants, &child_out.schemas)
            } else {
                VariantFacts::default()
            };
            let node_id = self.arena.push(None, child_ids);
            let mut result = (self.rewrite)(
                children.data,
                RewriteCtx {
                    scope: self.scope,
                    scope_layer: scope_layer.map(Rc::as_ref),
                    safe,
                    allow_ineq: flags.allow_ineq,
                    inputs: &child_out.safes,
                    props: Some(&node_props),
                    child_props: &mut [],
                    view: PropView::root(self.arena, Some(node_id)),
                },
            )?;
            let rewrite_transformed = result.transformed;
            if let Some((lc, rc)) = &join_consts {
                let join_target = match &mut result.data {
                    LogicalPlan::Filter { input, .. } => input.as_mut(),
                    other => other,
                };
                if drop_redundant_const_join_keys(
                    join_target,
                    &child_out.schemas[0],
                    &child_out.schemas[1],
                    lc,
                    rc,
                ) {
                    result.transformed = true;
                }
            }
            let final_props = if !self_needs_props {
                LogicalProperties::default()
            } else if rewrite_transformed {
                derive_rewritten_props(&result.data, node_props, &node_schema, self.scope)
            } else {
                node_props
            };
            let final_variants = if self_needs_region {
                if rewrite_transformed {
                    derive_variant_facts(
                        &result.data,
                        vec![variant_facts],
                        std::slice::from_ref(&node_schema),
                    )
                } else {
                    variant_facts
                }
            } else {
                VariantFacts::default()
            };
            let keep_id = if flags.keep_cache && !result.transformed {
                Some(node_id)
            } else {
                self.arena.truncate(mark);
                None
            };
            let defer_flush = keep_id.is_some();
            // Truncate arena BEFORE deriving enforced state so any boundary `Rc<ExactDomainMap>`
            // drops back to refcount 1 and updates in-place in O(1).
            let final_enforced = if self_needs_region {
                derive_post_rewrite_enforced(
                    &result.data,
                    rewrite_transformed,
                    child_out.enforced,
                    &child_out.schemas,
                    &node_schema,
                    defer_flush,
                )
            } else {
                EnforcedFacts::default()
            };
            let direct_consts = derive_post_rewrite_direct(
                &result.data,
                rewrite_transformed,
                child_out.directs,
                flags.allow_ineq,
            );
            result.transformed |= children.transformed;
            if !result.transformed && flags.allow_ineq && !flags.defer {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                plan: result,
                safe,
                props: final_props,
                schema: node_schema,
                cache_id: keep_id,
                variant_facts: final_variants,
                cte_scope: forwarded_scope,
                enforced: final_enforced,
                direct_consts,
            });
        }
        let (const_changed, custom) = apply_constant_rewrites(
            &mut children.data,
            flags.allow_ineq,
            safe,
            &mut child_out,
            forwarded_scope.clone(),
        )?;
        children.transformed |= const_changed;
        self.arena.truncate(mark);
        let (
            final_plan,
            final_safe,
            node_props,
            node_schema,
            enforced,
            direct_consts,
            variant_facts,
            cte_scope,
        ) = if let Some(c) = custom {
            (
                Transformed {
                    data: c.plan,
                    transformed: children.transformed,
                },
                c.safe,
                c.props,
                c.schema,
                c.enforced,
                c.direct_consts,
                c.variant_facts,
                c.cte_scope,
            )
        } else {
            let (node_props, node_schema) = if !self_needs_props {
                let schema = if !children.transformed
                    && let Some(id) = orig_id
                {
                    self.memo.schema_of(id)
                } else {
                    Arc::new(children.data.schema())
                };
                (LogicalProperties::default(), schema)
            } else {
                let node_props = self.derive_or_cache_props(
                    &children.data,
                    child_out.props,
                    &child_out.schemas,
                    PropCacheTarget::read_only(orig_id, scope_id, children.transformed),
                );
                let node_schema = node_props.schema.clone().expect("derived schema");
                (node_props, node_schema)
            };
            let enforced = if self_needs_region {
                derive_enforced_state(
                    &children.data,
                    child_out.enforced,
                    &child_out.schemas,
                    &node_schema,
                    false,
                )
            } else {
                EnforcedFacts::default()
            };
            let direct_consts =
                derive_direct_if_needed(&children.data, child_out.directs, flags.allow_ineq);
            let variant_facts = if self_needs_region {
                derive_variant_facts(&children.data, child_out.variants, &child_out.schemas)
            } else {
                VariantFacts::default()
            };
            (
                children,
                safe,
                node_props,
                node_schema,
                enforced,
                direct_consts,
                variant_facts,
                forwarded_scope,
            )
        };
        let cache_id = (flags.keep_cache && is_boundary_node(&final_plan.data)).then(|| {
            let vf = (!variant_facts.is_empty()).then(|| Rc::new(variant_facts.clone()));
            self.arena.push_full(
                Some(Rc::new(node_props.clone())),
                cte_scope.clone(),
                vf,
                enforced.clone(),
                Vec::new(),
            )
        });
        if !final_plan.transformed && flags.allow_ineq {
            if self_needs_props
                && let Some(id) = orig_id
                && !self
                    .memo
                    .features_of(id)
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                self.memo
                    .cache_properties_if_absent(id, scope_id, &node_props);
            }
            self.mark_equiv_fixed(orig_id, scope_id, final_safe);
        }
        Ok(PropagateOut {
            plan: final_plan,
            safe: final_safe,
            props: node_props,
            schema: node_schema,
            cache_id,
            variant_facts,
            cte_scope,
            enforced,
            direct_consts,
        })
    }
}

pub(super) fn rewrite_equivalence_node(
    mut p: LogicalPlan,
    ctx: RewriteCtx<'_>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    let scope = ctx.scope;
    let safe = ctx.safe;
    let allow_ineq = ctx.allow_ineq;
    let inputs = ctx.inputs;
    let key_bounds = match &mut p {
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Right),
            left,
            right,
            condition,
            ..
        } => Some((left, right, condition, None, true)),
        LogicalPlan::Join {
            kind:
                goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti),
            left,
            right,
            condition,
            ..
        } => Some((left, right, condition, None, false)),
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            condition,
            ..
        } if expr_is_infallible(&asof.left_time, Some(&left.schema_ref()))
            && expr_is_infallible(&asof.right_time, Some(&right.schema_ref())) =>
        {
            let asof_op = match asof.match_op {
                goose_ir::AsofMatchOp::GtEq => BinaryOp::GtEq,
                goose_ir::AsofMatchOp::Gt => BinaryOp::Gt,
                goose_ir::AsofMatchOp::LtEq => BinaryOp::LtEq,
                goose_ir::AsofMatchOp::Lt => BinaryOp::Lt,
            };
            Some((
                left,
                right,
                condition,
                Some((&asof.left_time, &asof.right_time, asof_op)),
                false,
            ))
        }
        _ => None,
    };
    if let Some((left, right, condition, asof_edge, reverse)) = key_bounds {
        let [left_props, right_props] = ctx.child_props else {
            unreachable!("join requires two child property entries");
        };
        let transformed = if reverse {
            propagate_key_bounds(
                (right, right_props),
                (left, left_props),
                condition.as_ref(),
                asof_edge,
                KeyBoundFlags {
                    reverse: true,
                    allow_ineq,
                    target_infallible: inputs[0],
                },
                scope,
            )?
        } else {
            propagate_key_bounds(
                (left, left_props),
                (right, right_props),
                condition.as_ref(),
                asof_edge,
                KeyBoundFlags {
                    reverse: false,
                    allow_ineq,
                    target_infallible: inputs[1],
                },
                scope,
            )?
        };
        return Ok(Transformed {
            data: p,
            transformed,
        });
    }
    if !in_region(&p) {
        return Ok(Transformed::no(p));
    }
    let props = ctx.props.expect("in-region node properties");
    if let LogicalPlan::Filter { input, predicate } = &p
        && matches!(input.as_ref(), LogicalPlan::TableScan(_))
        && !props.is_contradictory()
        && !predicate_may_have_col_edge(predicate)
    {
        return Ok(Transformed::no(p));
    }
    let schema = props
        .schema
        .as_deref()
        .map(Cow::Borrowed)
        .unwrap_or_else(|| Cow::Owned(p.schema()));
    let root_index = SchemaSlotIndex::new(&schema);
    let mut facts = Facts::new(allow_ineq);
    facts.collect(
        &p,
        scope,
        &root_index,
        safe || inputs.first() == Some(&true),
        ctx.view,
    );
    // A fallible contradiction must still run. Stop the entire region so
    // no tighter bound can circulate through the cycle next round.
    if props.is_contradictory() || facts.strict_cycle() {
        return Ok(if allow_ineq && (props.infallible || safe) {
            Transformed::yes(LogicalPlan::empty(schema.into_owned()))
        } else {
            Transformed::no(p)
        });
    }
    if facts.neighbors.is_empty() || facts.predicates.is_empty() {
        return Ok(Transformed::no(p));
    }
    let input_safe = match &p {
        LogicalPlan::Filter { .. } => safe || inputs.first().copied().unwrap_or(false),
        _ => safe || props.infallible,
    };
    if !input_safe {
        return Ok(Transformed::no(p));
    }
    // Compare with the restrictions before crossing edges. The join's output
    // properties already include equalities that may still need pushing to scans.
    #[derive(Eq, PartialEq)]
    enum BoundRank {
        Other,
        Upper(DataType, DomainCut),
        Lower(DataType, DomainCut),
        Equality,
    }
    impl Ord for BoundRank {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            let disc = |r: &Self| match r {
                Self::Other => 0u8,
                Self::Upper(..) => 1,
                Self::Lower(..) => 2,
                Self::Equality => 3,
            };
            match (self, other) {
                (Self::Upper(t1, c1), Self::Upper(t2, c2)) => {
                    t1.cmp(t2).then_with(|| c2.cmp_cut(c1))
                }
                (Self::Lower(t1, c1), Self::Lower(t2, c2)) => {
                    t1.cmp(t2).then_with(|| c1.cmp_cut(c2))
                }
                _ => disc(self).cmp(&disc(other)),
            }
        }
    }
    impl PartialOrd for BoundRank {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    struct QueueItem {
        rank: BoundRank,
        seq: usize,
        source: usize,
        pred: Expr,
        eq_only: bool,
    }
    impl Eq for QueueItem {}
    impl PartialEq for QueueItem {
        fn eq(&self, other: &Self) -> bool {
            self.rank == other.rank && self.seq == other.seq
        }
    }
    impl Ord for QueueItem {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            self.rank
                .cmp(&other.rank)
                .then_with(|| other.seq.cmp(&self.seq))
        }
    }
    impl PartialOrd for QueueItem {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    let is_ineq_transferable = |e: &Expr, field: &Field| -> bool {
        if let Some((op, _)) = literal_comparison(e, &field.data_type) {
            return matches!(
                op,
                BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
            );
        }
        matches!(
            e,
            Expr::Between {
                low,
                high,
                negated: false,
                ..
            } if low.get_type() == field.data_type && high.get_type() == field.data_type
        )
    };
    let bound_endpoint = |e: &Expr, field: &Field| -> Option<(bool /* is_lower */, DomainCut)> {
        let (op, Expr::Literal(v)) = literal_comparison(e, &field.data_type)? else {
            return None;
        };
        if v.is_null()
            || matches!(v, ScalarValue::Float32(x) if x.is_nan())
            || matches!(v, ScalarValue::Float64(x) if x.is_nan())
        {
            return None;
        }
        match op {
            BinaryOp::Gt => Some((true, DomainCut::After(v.clone()))),
            BinaryOp::GtEq => Some((true, DomainCut::Before(v.clone()))),
            BinaryOp::Lt => Some((false, DomainCut::Before(v.clone()))),
            BinaryOp::LtEq => Some((false, DomainCut::After(v.clone()))),
            _ => None,
        }
    };
    let bound_rank = |e: &Expr, field: &Field| -> BoundRank {
        if !is_ineq_transferable(e, field) {
            return BoundRank::Other;
        }
        if matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Eq,
                ..
            }
        ) {
            return BoundRank::Equality;
        }
        match bound_endpoint(e, field) {
            Some((true, cut)) => BoundRank::Lower(field.data_type.clone(), cut),
            Some((false, cut)) => BoundRank::Upper(field.data_type.clone(), cut),
            None => BoundRank::Other,
        }
    };

    let mut known = facts.domains;
    let mut queued_ineq = HashMap::<usize, ProvenDomain>::new();
    let mut dispatched_ineq = HashMap::<usize, ProvenDomain>::new();
    let mut queue = std::collections::BinaryHeap::with_capacity(facts.predicates.len());
    let mut next_seq = 0usize;
    let mut push_item = |queue: &mut std::collections::BinaryHeap<QueueItem>,
                         rank: BoundRank,
                         source: usize,
                         pred: Expr,
                         eq_only: bool| {
        let seq = next_seq;
        next_seq += 1;
        queue.push(QueueItem {
            rank,
            seq,
            source,
            pred,
            eq_only,
        });
    };
    for (i, pred) in facts.predicates {
        let field = schema.field(i);
        if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&pred, &root_index) {
            let d = compact(d);
            known
                .entry(i)
                .and_modify(|a| tighten_known(a, &d))
                .or_insert_with(|| d.clone());
            if expr_is_infallible(&pred, Some(&schema)) && is_ineq_transferable(&pred, field) {
                queued_ineq
                    .entry(i)
                    .and_modify(|a| *a = compact(a.intersect(&d)))
                    .or_insert(d);
            }
        }
        // Split BETWEEN endpoints independently so mixed-type bounds (e.g. Int64 low,
        // Float64 high) still prioritize each eligible endpoint in the heap while
        // restricting any residual BETWEEN to `Eq` edges only.
        if let Expr::Between {
            low,
            high,
            negated: false,
            ..
        } = &pred
            && expr_is_infallible(&pred, Some(&schema))
        {
            let Some(column) = root_index.resolved_col_ref(i) else {
                continue;
            };
            let mut both_split = true;
            for (bound_expr, is_low) in [(low.as_ref(), true), (high.as_ref(), false)] {
                let endpoint = if is_low {
                    column.clone().gte(bound_expr.clone())
                } else {
                    column.clone().lte(bound_expr.clone())
                };
                if bound_endpoint(&endpoint, field).is_some() {
                    if let Some((_, ed)) =
                        ProvenDomain::from_predicate_with_index(&endpoint, &root_index)
                    {
                        let ed = compact(ed);
                        queued_ineq
                            .entry(i)
                            .and_modify(|a| *a = compact(a.intersect(&ed)))
                            .or_insert(ed);
                    }
                    let rank = bound_rank(&endpoint, field);
                    push_item(&mut queue, rank, i, endpoint, false);
                } else {
                    both_split = false;
                }
            }
            if !both_split {
                push_item(&mut queue, BoundRank::Other, i, pred, true);
            }
            continue;
        }
        let rank = bound_rank(&pred, field);
        push_item(&mut queue, rank, i, pred, false);
    }

    let mut best_lower = HashMap::<usize, (usize, DomainCut, Expr)>::new();
    let mut best_upper = HashMap::<usize, (usize, DomainCut, Expr)>::new();
    let mut other_inferred = Vec::<(usize, usize, Expr)>::new();
    let mut inferred_seq = 0usize;

    while let Some(QueueItem {
        source,
        pred: predicate,
        eq_only,
        ..
    }) = queue.pop()
    {
        if !expr_is_infallible(&predicate, Some(&schema)) {
            continue;
        }
        let field = schema.field(source);
        if is_ineq_transferable(&predicate, field)
            && let Some((_, d)) = ProvenDomain::from_predicate_with_index(&predicate, &root_index)
        {
            if dispatched_ineq
                .get(&source)
                .is_some_and(|old| old.is_subset_of(&d))
            {
                continue;
            }
            let d = compact(d);
            dispatched_ineq
                .entry(source)
                .and_modify(|a| *a = compact(a.intersect(&d)))
                .or_insert(d);
        }
        for &(i, edge) in facts.neighbors.get(&source).into_iter().flatten() {
            if eq_only && edge != BinaryOp::Eq {
                continue;
            }
            let dest = schema.field(i);
            let Some(rewrite) = transfer_indexed(&predicate, edge, &root_index, source, i) else {
                continue;
            };
            if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&rewrite, &root_index) {
                if queued_ineq.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                    continue;
                }
                // Each literal visits a column once per comparison direction and
                // strictness.
                if !ExprKey::with_index(&rewrite, &root_index).is_some_and(|k| facts.seen.insert(k))
                {
                    continue;
                }
                if is_ineq_transferable(&rewrite, dest) {
                    let queued = compact(d.clone());
                    queued_ineq
                        .entry(i)
                        .and_modify(|a| *a = compact(a.intersect(&queued)))
                        .or_insert(queued);
                }
                let rank = bound_rank(&rewrite, dest);
                let is_between = matches!(rewrite, Expr::Between { negated: false, .. });
                push_item(&mut queue, rank, i, rewrite.clone(), is_between);
                if known.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                    continue;
                }
                let d = compact(d);
                known
                    .entry(i)
                    .and_modify(|a| tighten_known(a, &d))
                    .or_insert(d);
            } else if dest.data_type == DataType::Variant {
                if !ExprKey::with_index(&rewrite, &root_index).is_some_and(|k| facts.seen.insert(k))
                {
                    continue;
                }
                let is_between = matches!(rewrite, Expr::Between { negated: false, .. });
                push_item(&mut queue, BoundRank::Other, i, rewrite.clone(), is_between);
            } else {
                continue;
            }
            let seq = inferred_seq;
            inferred_seq += 1;
            if let Some((is_lower, cut)) = bound_endpoint(&rewrite, dest) {
                let (map, better) = if is_lower {
                    (&mut best_lower, std::cmp::Ordering::Greater)
                } else {
                    (&mut best_upper, std::cmp::Ordering::Less)
                };
                match map.entry(i) {
                    std::collections::hash_map::Entry::Occupied(mut e)
                        if cut.cmp_cut(&e.get().1) == better =>
                    {
                        *e.get_mut() = (seq, cut, rewrite);
                    }
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert((seq, cut, rewrite));
                    }
                    _ => {}
                }
            } else {
                other_inferred.push((seq, i, rewrite));
            }
        }
    }
    let mut col_first_seq = HashMap::<usize, usize>::new();
    let mut candidates =
        Vec::with_capacity(other_inferred.len() + best_lower.len() + best_upper.len());
    let mut record_cand = |seq: usize, kind: u8, i: usize, pred: Expr| {
        col_first_seq
            .entry(i)
            .and_modify(|m| *m = (*m).min(seq))
            .or_insert(seq);
        candidates.push((seq, kind, i, pred));
    };
    for (seq, i, pred) in other_inferred {
        record_cand(seq, 0, i, pred);
    }
    for (i, (seq, _, pred)) in best_lower {
        record_cand(seq, 1, i, pred);
    }
    for (i, (seq, _, pred)) in best_upper {
        record_cand(seq, 2, i, pred);
    }
    candidates.sort_by_key(|(seq, kind, i, _)| (col_first_seq[i], *kind, *seq));
    let mut implies_memo =
        HashMap::<(usize, ProvenDomain, Option<ProvenDomain>), Option<bool>>::new();
    let mut inferred = Vec::with_capacity(candidates.len());
    for (_, _, i, rewrite) in candidates {
        if !facts.boundaries.get(&i).is_some_and(|b| {
            if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&rewrite, &root_index) {
                // Consult `ExactDomainMap` for both single-interval and multi-range
                // candidates, memoizing by shared `ExactSlotDomain` identity so aliases
                // never repeat expensive discrete exclusion scans.
                let exact_implied = b.exact.and_then(|m| {
                    let Some(entry) = m.slot_entry(b.slot) else {
                        return Some(false);
                    };
                    if Rc::strong_count(entry) > 1 {
                        let key = (
                            Rc::as_ptr(entry) as usize,
                            d.clone(),
                            b.props_domain.cloned(),
                        );
                        *implies_memo
                            .entry(key)
                            .or_insert_with(|| entry.implies(&d, b.props_domain))
                    } else {
                        entry.implies(&d, b.props_domain)
                    }
                });
                // A fragmented exact cache cannot disprove enforcement
                // through casts. Skip this optional inference on overflow.
                if b.exact.is_some() && exact_implied != Some(false) {
                    return true;
                }
                if b.opaque == Some(false) {
                    return false;
                }
            }
            EnforcedState::new().prove(
                b.plan,
                &rewrite,
                scope,
                &[],
                b.cached_scope.as_deref(),
                ctx.scope_layer,
            ) != Enforced::No
        }) {
            inferred.push(rewrite);
        }
    }
    match combine_conjunction(inferred) {
        Some(predicate) => Ok(Transformed::yes(LogicalPlan::Filter {
            input: Box::new(p),
            predicate,
        })),
        None => Ok(Transformed::no(p)),
    }
}
