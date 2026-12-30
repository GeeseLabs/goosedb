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
use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::VecDeque;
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

use crate::algebra::CteBlockAnalysis;
use crate::algebra::Scope;
use crate::algebra::derive_node_props_with_output_schema;
use crate::algebra::node_is_infallible_with_schemas;
use crate::algebra::plan_is_infallible_memo;
use crate::algebra::restore_scope;
use crate::rules::equivalence::DirectConsts;
use crate::rules::equivalence::classes::Facts;
use crate::rules::equivalence::classes::literal_comparison;
use crate::rules::equivalence::classes::predicate_may_have_col_edge;
use crate::rules::equivalence::classes::transfer_indexed;
use crate::rules::equivalence::compact;
use crate::rules::equivalence::constants::ChildOutputs;
use crate::rules::equivalence::constants::KeyBoundFlags;
use crate::rules::equivalence::constants::apply_constant_rewrites;
use crate::rules::equivalence::constants::derive_direct_if_needed;
use crate::rules::equivalence::constants::derive_post_rewrite_direct;
use crate::rules::equivalence::constants::drop_redundant_const_join_keys;
use crate::rules::equivalence::constants::propagate_key_bounds;
use crate::rules::equivalence::tighten_known;
use crate::support::bindings::ExprKey;

#[derive(Clone, Copy)]
pub(crate) struct PropagateFlags {
    /// The parent belongs to the same or an adjacent inner-join region.
    pub(crate) in_region: bool,
    pub(crate) allow_ineq: bool,
    pub(crate) need_props: bool,
}

/// Properties of the inputs to a connected inner-join region. Filters are transparent.
#[derive(Clone)]
pub(crate) enum Region {
    Input(Option<Arc<LogicalProperties>>),
    Join(Rc<(Region, Region)>),
}

impl Region {
    fn input(plan: &LogicalPlan, flags: PropagateFlags, props: &Arc<LogicalProperties>) -> Self {
        // Scan filters are advisory. Literal rows gain nothing from another filter check.
        let known = flags.in_region
            && !in_region(plan)
            && !matches!(plan, LogicalPlan::TableScan(_) | LogicalPlan::Values { .. });
        Self::Input(known.then(|| Arc::clone(props)))
    }
}

pub(crate) fn in_region(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Filter { .. }
            | LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                ..
            }
    )
}

pub(crate) struct PropagateOut {
    pub(crate) plan: Transformed<LogicalPlan>,
    safe: bool,
    props: Arc<LogicalProperties>,
    schema: Arc<Schema>,
    region: Region,
    direct_consts: DirectConsts,
}

struct RegionCtx<'a> {
    safe: bool,
    first_input_safe: bool,
    allow_ineq: bool,
    props: &'a LogicalProperties,
    region: &'a Region,
}

fn derive_rewritten_props(
    rewritten: &LogicalPlan,
    orig_props: &Arc<LogicalProperties>,
    orig_schema: &Schema,
    scope: &mut Scope,
) -> Arc<LogicalProperties> {
    Arc::new(match rewritten {
        LogicalPlan::Values { rows, .. } if rows.is_empty() => {
            LogicalProperties::from_children(rewritten, vec![])
        }
        LogicalPlan::Filter { .. } => LogicalProperties::from_shared_with_schemas(
            rewritten,
            std::slice::from_ref(orig_props),
            &[orig_schema],
        ),
        _ => LogicalProperties::in_scope_mut(rewritten, scope),
    })
}

pub(crate) struct PropagateCtx<'a> {
    pub(crate) scope: &'a mut Scope,
    pub(crate) analysis: &'a CteBlockAnalysis,
    pub(crate) memo: &'a mut PlanMemo,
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

impl PropagateCtx<'_> {
    fn derive_or_cache_props(
        &mut self,
        plan: &LogicalPlan,
        child_props: &[Arc<LogicalProperties>],
        child_schemas: &[Arc<Schema>],
        cache: PropCacheTarget,
    ) -> Arc<LogicalProperties> {
        if !cache.transformed
            && let Some(id) = cache.id
            && let Some(cached) = self.memo.cached_properties(id, cache.scope)
        {
            return cached;
        }
        let out_schema = (!cache.transformed)
            .then(|| cache.id.map(|id| self.memo.schema_of(id)))
            .flatten();
        let derived = Arc::new(derive_node_props_with_output_schema(
            plan,
            self.scope,
            child_props,
            child_schemas,
            out_schema,
        ));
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
                .set_bool_fact(id, scope_id, crate::MemoFactTag::EquivSafeInv as u8, safe);
            self.memo
                .mark_subtree_fixed(id, scope_id, crate::SubtreePassTag::EquivInv as u8);
        }
    }

    #[stacksafe::stacksafe]
    pub(crate) fn propagate(
        &mut self,
        mut plan: LogicalPlan,
        flags: PropagateFlags,
        orig_id: Option<PlanId>,
        scope_id: ScopeId,
        env: &CteEnv<'_>,
    ) -> Result<PropagateOut, goose_ir::IrError> {
        // A region node must still hand the facts of its inputs to the region's root.
        if flags.allow_ineq
            && !(flags.in_region && in_region(&plan))
            && let Some(id) = orig_id
            && self
                .memo
                .is_subtree_fixed(id, scope_id, crate::SubtreePassTag::EquivInv as u8)
            && let Some(safe) =
                self.memo
                    .get_bool_fact(id, scope_id, crate::MemoFactTag::EquivSafeInv as u8)
        {
            let (props, schema) = if flags.need_props {
                let mut props = self.memo.properties_with_env(&plan, id, scope_id, env);
                if matches!(&plan, LogicalPlan::WithCtes { .. }) && props.infallible && !safe {
                    Arc::make_mut(&mut props).infallible = false;
                }
                let schema = props
                    .schema
                    .clone()
                    .unwrap_or_else(|| self.memo.schema_of(id));
                (props, schema)
            } else {
                (
                    Arc::new(LogicalProperties::default()),
                    self.memo.schema_of(id),
                )
            };
            return Ok(PropagateOut {
                region: Region::input(&plan, flags, &props),
                plan: Transformed::no(plan),
                safe,
                props,
                schema,
                direct_consts: DirectConsts::new(),
            });
        }
        if let LogicalPlan::TableScan(spec) = &plan {
            let safe =
                spec.filters.is_empty() || node_is_infallible_with_schemas(&plan, self.scope, &[]);
            let (props, schema) = if flags.need_props {
                let props = self.derive_or_cache_props(
                    &plan,
                    &[],
                    &[],
                    PropCacheTarget::new(orig_id, scope_id, false),
                );
                let schema = props.schema.clone().expect("derived schema");
                (props, schema)
            } else {
                let schema = orig_id
                    .map(|id| self.memo.schema_of(id))
                    .unwrap_or_else(|| Arc::new(plan.schema()));
                (Arc::new(LogicalProperties::default()), schema)
            };
            if flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                plan: Transformed::no(plan),
                safe,
                props,
                schema,
                region: Region::Input(None),
                direct_consts: DirectConsts::new(),
            });
        }
        if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
            let orig_child_ids =
                orig_id.map(|id| crate::support::bindings::cte_children(self.memo, id, ctes, body));
            let with_ptr = ctes.as_ptr() as usize;
            let mut undo = Vec::with_capacity(ctes.len());
            let outcome = (|| -> Result<_, goose_ir::IrError> {
                let mut changed = false;
                let mut safe = true;
                let mut cur_scope_id = scope_id;
                let mut env_defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                    Vec::with_capacity(ctes.len());
                for (idx, def) in ctes.iter_mut().enumerate() {
                    let prev = self.scope.remove(&def.id);
                    undo.push((def.id, prev));
                    let def_scope_id = self.memo.mask_scope(cur_scope_id, def.id);
                    let def_orig_id = orig_child_ids.as_ref().map(|(ids, _)| ids[idx]);
                    let def_flags = PropagateFlags {
                        in_region: false,
                        allow_ineq: flags.allow_ineq && !self.analysis.is_blocked(with_ptr, def.id),
                        need_props: true,
                    };
                    let def_env =
                        (!env_defs.is_empty()).then(|| CteEnv::push_defs(env, env_defs.clone()));
                    let out = self.propagate(
                        def.plan.take(),
                        def_flags,
                        def_orig_id,
                        def_scope_id,
                        def_env.as_ref().unwrap_or(env),
                    )?;
                    drop(def_env);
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
                    let mut def_props = Arc::unwrap_or_clone(out.props);
                    def_props.infallible |= out.safe;
                    self.scope.insert(def.id, def_props);
                }
                let body_orig_id = orig_child_ids.as_ref().map(|(_, body)| *body);
                let body_env = (!env_defs.is_empty()).then(|| CteEnv::push_defs(env, env_defs));
                let mut out = self.propagate(
                    body.take(),
                    PropagateFlags {
                        in_region: false,
                        ..flags
                    },
                    body_orig_id,
                    cur_scope_id,
                    body_env.as_ref().unwrap_or(env),
                )?;
                **body = out.plan.data.take();
                out.plan.transformed |= changed;
                if out.props.infallible && !safe {
                    Arc::make_mut(&mut out.props).infallible = false;
                }
                out.safe &= safe;
                Ok(out)
            })();
            restore_scope(self.scope, undo);
            let mut out = outcome?;
            if !out.plan.transformed && flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, out.safe);
            }
            out.region = Region::input(&plan, flags, &out.props);
            out.plan.data = plan;
            return Ok(out);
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
                in_region: false,
                allow_ineq,
                need_props: true,
            };
            let (l_out, r_out, run_rewrite) = match order {
                NonInnerJoinOrder::RightFirst => {
                    let r_out = self.propagate(
                        right.take(),
                        child_flags(flags.allow_ineq),
                        right_orig,
                        scope_id,
                        env,
                    )?;
                    let l_out = self.propagate(
                        left.take(),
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
                        child_flags(flags.allow_ineq),
                        left_orig,
                        scope_id,
                        env,
                    )?;
                    let r_out = self.propagate(
                        right.take(),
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
                        child_flags(flags.allow_ineq && r_safe_pre),
                        left_orig,
                        scope_id,
                        env,
                    )?;
                    let r_out = self.propagate(
                        right.take(),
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
            let mut result = Transformed::no(plan);
            if run_rewrite {
                result.transformed = propagate_outer_keys(
                    &mut result.data,
                    &mut child_props,
                    flags.allow_ineq,
                    [l_out.safe, r_out.safe],
                )?;
            }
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
            let (props, schema) = if !flags.need_props {
                let schema = if !result.transformed
                    && let Some(id) = orig_id
                {
                    self.memo.schema_of(id)
                } else {
                    Arc::new(result.data.schema())
                };
                (Arc::new(LogicalProperties::default()), schema)
            } else {
                let props = self.derive_or_cache_props(
                    &result.data,
                    &child_props,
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
            if !result.transformed && flags.allow_ineq {
                self.mark_equiv_fixed(orig_id, scope_id, safe);
            }
            return Ok(PropagateOut {
                region: Region::input(&result.data, flags, &props),
                plan: result,
                safe,
                props,
                schema,
                direct_consts,
            });
        }
        // Collect facts once per connected region, not once for every join prefix.
        let region = in_region(&plan);
        let child_flags = PropagateFlags {
            in_region: region,
            allow_ineq: flags.allow_ineq,
            need_props: region
                || flags.need_props
                || matches!(
                    &plan,
                    LogicalPlan::Union { .. }
                        | LogicalPlan::Project { .. }
                        | LogicalPlan::Aggregate { .. }
                ),
        };
        let orig_child_ids = orig_id.map(|id| self.memo.child_ids_of(id).to_vec());
        let mut child_out = ChildOutputs::default();
        let mut regions = Vec::new();
        let mut children = goose_ir::map_plan_children(plan, |p| {
            let cid = orig_child_ids
                .as_ref()
                .and_then(|ids| ids.get(child_out.safes.len()).copied());
            let out = self.propagate(p, child_flags, cid, scope_id, env)?;
            child_out.safes.push(out.safe);
            child_out.props.push(out.props);
            child_out.schemas.push(out.schema);
            child_out.directs.push(out.direct_consts);
            regions.push(out.region);
            Ok(out.plan)
        })?;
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
        if region {
            return self
                .propagate_region(children, child_out, regions, flags, safe, orig_id, scope_id);
        }
        let (const_changed, custom) =
            apply_constant_rewrites(&mut children.data, flags.allow_ineq, safe, &mut child_out)?;
        children.transformed |= const_changed;
        let (plan, safe, props, schema, direct_consts) = if let Some(c) = custom {
            let plan = Transformed {
                data: c.plan,
                transformed: children.transformed,
            };
            (plan, c.safe, c.props, c.schema, c.direct_consts)
        } else {
            let (props, schema) = if flags.need_props {
                let props = self.derive_or_cache_props(
                    &children.data,
                    &child_out.props,
                    &child_out.schemas,
                    PropCacheTarget::read_only(orig_id, scope_id, children.transformed),
                );
                let schema = props.schema.clone().expect("derived schema");
                (props, schema)
            } else {
                let schema = if !children.transformed
                    && let Some(id) = orig_id
                {
                    self.memo.schema_of(id)
                } else {
                    Arc::new(children.data.schema())
                };
                (Arc::new(LogicalProperties::default()), schema)
            };
            let direct_consts =
                derive_direct_if_needed(&children.data, child_out.directs, flags.allow_ineq);
            (children, safe, props, schema, direct_consts)
        };
        if !plan.transformed && flags.allow_ineq {
            if flags.need_props
                && let Some(id) = orig_id
                && !self
                    .memo
                    .features_of(id)
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                self.memo.cache_properties_if_absent(id, scope_id, &props);
            }
            self.mark_equiv_fixed(orig_id, scope_id, safe);
        }
        Ok(PropagateOut {
            region: Region::input(&plan.data, flags, &props),
            plan,
            safe,
            props,
            schema,
            direct_consts,
        })
    }

    /// Finish a filter or inner join. Only the root of an infallible region infers filters.
    #[expect(
        clippy::too_many_arguments,
        reason = "carries one node's child results"
    )]
    fn propagate_region(
        &mut self,
        mut node: Transformed<LogicalPlan>,
        mut children: ChildOutputs,
        regions: Vec<Region>,
        flags: PropagateFlags,
        safe: bool,
        orig_id: Option<PlanId>,
        scope_id: ScopeId,
    ) -> Result<PropagateOut, goose_ir::IrError> {
        let is_join = matches!(node.data, LogicalPlan::Join { .. });
        if !safe {
            // Finish safe child regions before considering a fallible filter.
            let mut next = 0usize;
            let rewritten = goose_ir::map_plan_children(node.data, |p| {
                let i = next;
                next += 1;
                if !children.safes[i] || !in_region(&p) {
                    return Ok(Transformed::no(p));
                }
                let out = rewrite_region(
                    p,
                    RegionCtx {
                        safe: true,
                        first_input_safe: true,
                        allow_ineq: flags.allow_ineq,
                        props: &children.props[i],
                        region: &regions[i],
                    },
                )?;
                if out.transformed {
                    children.props[i] = derive_rewritten_props(
                        &out.data,
                        &children.props[i],
                        &children.schemas[i],
                        self.scope,
                    );
                    children.directs[i] = derive_direct_if_needed(
                        &out.data,
                        vec![std::mem::take(&mut children.directs[i])],
                        flags.allow_ineq,
                    );
                }
                Ok(out)
            })?;
            node = Transformed {
                data: rewritten.data,
                transformed: node.transformed || rewritten.transformed,
            };
        }
        if is_join
            && drop_redundant_const_join_keys(
                &mut node.data,
                &children.schemas[0],
                &children.schemas[1],
                &children.props[0].constants,
                &children.props[1].constants,
            )
        {
            node.transformed = true;
        }
        let mut regions = regions.into_iter();
        let region = match (regions.next(), regions.next()) {
            (Some(l), Some(r)) => Region::Join(Rc::new((l, r))),
            (first, _) => first.unwrap_or(Region::Input(None)),
        };
        let first_input_safe = children.safes.first() == Some(&true);
        let mut props = self.derive_or_cache_props(
            &node.data,
            &children.props,
            &children.schemas,
            PropCacheTarget::new(orig_id, scope_id, node.transformed),
        );
        let schema = props.schema.clone().expect("derived schema");
        let mut rewritten = false;
        if if safe { !flags.in_region } else { !is_join } {
            let out = rewrite_region(
                node.data,
                RegionCtx {
                    safe,
                    first_input_safe,
                    allow_ineq: flags.allow_ineq,
                    props: &props,
                    region: &region,
                },
            )?;
            rewritten = out.transformed;
            node = Transformed {
                data: out.data,
                transformed: node.transformed || rewritten,
            };
            if rewritten && flags.need_props {
                props = derive_rewritten_props(&node.data, &props, &schema, self.scope);
            }
        }
        let direct_consts =
            derive_post_rewrite_direct(&node.data, rewritten, children.directs, flags.allow_ineq);
        if !node.transformed && flags.allow_ineq && !flags.in_region {
            self.mark_equiv_fixed(orig_id, scope_id, safe);
        }
        Ok(PropagateOut {
            plan: node,
            safe,
            props,
            schema,
            region,
            direct_consts,
        })
    }
}

/// Restrict the null-extended or probed side of a join by the bounds of the preserved keys.
fn propagate_outer_keys(
    plan: &mut LogicalPlan,
    props: &mut [Arc<LogicalProperties>],
    allow_ineq: bool,
    [left_safe, right_safe]: [bool; 2],
) -> Result<bool, goose_ir::IrError> {
    let [left_props, right_props] = props else {
        unreachable!("join requires two child property entries");
    };
    let LogicalPlan::Join {
        left,
        right,
        kind,
        condition,
        ..
    } = plan
    else {
        return Ok(false);
    };
    let condition = condition.as_ref();
    let flags = |reverse, target_infallible| KeyBoundFlags {
        reverse,
        allow_ineq,
        target_infallible,
    };
    match kind {
        goose_ir::JoinKind::Regular(JoinType::Right) => propagate_key_bounds(
            (right, right_props),
            (left, left_props),
            condition,
            None,
            flags(true, left_safe),
        ),
        goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti) => {
            propagate_key_bounds(
                (left, left_props),
                (right, right_props),
                condition,
                None,
                flags(false, right_safe),
            )
        }
        goose_ir::JoinKind::Asof(asof)
            if expr_is_infallible(&asof.left_time, Some(&left.schema_ref()))
                && expr_is_infallible(&asof.right_time, Some(&right.schema_ref())) =>
        {
            let op = match asof.match_op {
                goose_ir::AsofMatchOp::GtEq => BinaryOp::GtEq,
                goose_ir::AsofMatchOp::Gt => BinaryOp::Gt,
                goose_ir::AsofMatchOp::LtEq => BinaryOp::LtEq,
                goose_ir::AsofMatchOp::Lt => BinaryOp::Lt,
            };
            propagate_key_bounds(
                (left, left_props),
                (right, right_props),
                condition,
                Some((&asof.left_time, &asof.right_time, op)),
                flags(false, right_safe),
            )
        }
        _ => Ok(false),
    }
}

/// An endpoint of a restriction, used to visit the strongest restrictions first.
#[derive(Clone)]
enum Strength {
    Other,
    Upper(DataType, DomainCut),
    Lower(DataType, DomainCut),
    Equality,
}

impl Strength {
    fn new(e: &Expr, field: &Field) -> Self {
        let Some((op, Expr::Literal(v))) = literal_comparison(e, &field.data_type) else {
            return Self::Other;
        };
        if op == BinaryOp::Eq {
            return Self::Equality;
        }
        if v.is_null()
            || matches!(v, ScalarValue::Float32(x) if x.is_nan())
            || matches!(v, ScalarValue::Float64(x) if x.is_nan())
        {
            return Self::Other;
        }
        let dt = field.data_type.clone();
        match op {
            BinaryOp::Gt => Self::Lower(dt, DomainCut::After(v.clone())),
            BinaryOp::GtEq => Self::Lower(dt, DomainCut::Before(v.clone())),
            BinaryOp::Lt => Self::Upper(dt, DomainCut::Before(v.clone())),
            BinaryOp::LtEq => Self::Upper(dt, DomainCut::After(v.clone())),
            _ => Self::Other,
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Self::Equality => 0,
            Self::Lower(..) => 1,
            Self::Upper(..) => 2,
            Self::Other => 3,
        }
    }

    fn strongest_first(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Lower(t1, a), Self::Lower(t2, b)) => t2.cmp(t1).then_with(|| b.cmp_cut(a)),
            (Self::Upper(t1, a), Self::Upper(t2, b)) => t2.cmp(t1).then_with(|| a.cmp_cut(b)),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}

/// Exclusions keep almost every row, so copying one to an equal column costs more to
/// evaluate than it saves.
fn is_selective(e: &Expr) -> bool {
    !matches!(
        e,
        Expr::BinaryExpr {
            op: BinaryOp::NotEq,
            ..
        } | Expr::InList { negated: true, .. }
            | Expr::Between { negated: true, .. }
    )
}

/// Copy selective restrictions between the equal columns of a region, or empty the region
/// when its restrictions contradict each other.
fn rewrite_region(
    p: LogicalPlan,
    ctx: RegionCtx<'_>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    let RegionCtx {
        safe,
        first_input_safe,
        allow_ineq,
        props,
        region,
    } = ctx;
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
    facts.collect(&p, &root_index, safe || first_input_safe, region);
    // A fallible contradiction must still run. Stop the entire region so
    // no tighter bound can circulate through the cycle next round.
    if props.is_contradictory() || facts.strict_cycle() {
        return Ok(if allow_ineq && (props.infallible || safe) {
            Transformed::yes(LogicalPlan::empty(schema.into_owned()))
        } else {
            Transformed::no(p)
        });
    }
    let input_safe = match &p {
        LogicalPlan::Filter { .. } => safe || first_input_safe,
        _ => safe || props.infallible,
    };
    if !input_safe || facts.predicates.is_empty() || !facts.has_equality() {
        return Ok(Transformed::no(p));
    }

    let domain_of =
        |e: &Expr| ProvenDomain::from_predicate_with_index(e, &root_index).map(|(_, d)| compact(d));
    let meet = |map: &mut HashMap<usize, ProvenDomain>, i: usize, d: &ProvenDomain| {
        map.entry(i)
            .and_modify(|old| *old = compact(old.intersect(d)))
            .or_insert_with(|| d.clone());
    };
    // Compare with the restrictions before crossing edges. The join's output
    // properties already include equalities that may still need pushing to scans.
    let mut known = std::mem::take(&mut facts.domains);
    // Restrictions already queued for each column, which reach its whole class.
    let mut queued = HashMap::<usize, ProvenDomain>::new();
    let mut work = Vec::with_capacity(facts.predicates.len());
    for (i, pred) in std::mem::take(&mut facts.predicates) {
        let domain = domain_of(&pred);
        if let Some(d) = &domain {
            known
                .entry(i)
                .and_modify(|old| tighten_known(old, d))
                .or_insert_with(|| d.clone());
        }
        if !is_selective(&pred) || !expr_is_infallible(&pred, Some(&schema)) {
            continue;
        }
        let field = schema.field(i);
        // Rank both ends of BETWEEN separately. An end of another type stays in the whole.
        if let Expr::Between { low, high, .. } = &pred
            && let Some(column) = root_index.resolved_col_ref(i)
        {
            let ends = [
                column.clone().gte((**low).clone()),
                column.lte((**high).clone()),
            ];
            let mut split = true;
            for end in ends {
                let strength = Strength::new(&end, field);
                if matches!(strength, Strength::Other) {
                    split = false;
                    continue;
                }
                if let Some(d) = domain_of(&end) {
                    meet(&mut queued, i, &d);
                }
                work.push((strength, i, end));
            }
            if !split {
                work.push((Strength::Other, i, pred));
            }
            continue;
        }
        let strength = Strength::new(&pred, field);
        if !matches!(strength, Strength::Other)
            && let Some(d) = &domain
        {
            meet(&mut queued, i, d);
        }
        work.push((strength, i, pred));
    }
    work.sort_by(|a, b| a.0.strongest_first(&b.0));

    struct Inferred {
        seq: usize,
        rank: u8,
        slot: usize,
        pred: Expr,
    }
    let mut inferred = Vec::<Inferred>::new();
    let mut seq = 0usize;
    for group in work.chunk_by(|a, b| a.0.strongest_first(&b.0).is_eq()) {
        let mut queue: VecDeque<(usize, Expr)> =
            group.iter().map(|(_, i, e)| (*i, e.clone())).collect();
        while let Some((source, predicate)) = queue.pop_front() {
            for &(i, edge) in facts.neighbors.get(&source).into_iter().flatten() {
                if edge != BinaryOp::Eq {
                    continue;
                }
                let Some(pred) = transfer_indexed(&predicate, &root_index, source, i) else {
                    continue;
                };
                let dest = schema.field(i);
                let domain = ProvenDomain::from_predicate_with_index(&pred, &root_index);
                if domain.is_none() && dest.data_type != DataType::Variant {
                    continue;
                }
                let domain = domain.map(|(_, d)| d);
                if let Some(d) = &domain
                    && queued.get(&i).is_some_and(|old| old.is_subset_of(d))
                {
                    continue;
                }
                // Each literal visits a column once per comparison.
                if !ExprKey::with_index(&pred, &root_index).is_some_and(|k| facts.seen.insert(k)) {
                    continue;
                }
                let strength = Strength::new(&pred, dest);
                queue.push_back((i, pred.clone()));
                if let Some(d) = &domain {
                    let bounded = compact(d.clone());
                    if !matches!(strength, Strength::Other) {
                        meet(&mut queued, i, &bounded);
                    }
                    if known.get(&i).is_some_and(|old| old.is_subset_of(d)) {
                        continue;
                    }
                    known
                        .entry(i)
                        .and_modify(|old| tighten_known(old, &bounded))
                        .or_insert(bounded);
                }
                let rank = strength.rank();
                if matches!(strength, Strength::Lower(..) | Strength::Upper(..)) {
                    // A bound that was not implied replaces the weaker one before it.
                    inferred.retain(|c| c.slot != i || c.rank != rank);
                }
                inferred.push(Inferred {
                    seq,
                    rank: if matches!(strength, Strength::Equality | Strength::Other) {
                        0
                    } else {
                        rank
                    },
                    slot: i,
                    pred,
                });
                seq += 1;
            }
        }
    }
    let mut first = HashMap::<usize, usize>::new();
    for c in &inferred {
        let seq = first.entry(c.slot).or_insert(c.seq);
        *seq = c.seq.min(*seq);
    }
    inferred.sort_by_key(|c| (first[&c.slot], c.rank, c.seq));
    let predicates = inferred
        .into_iter()
        .filter(|c| {
            let domain = ProvenDomain::from_predicate_with_index(&c.pred, &root_index);
            !facts.enforced(c.slot, &c.pred, domain.as_ref().map(|(_, d)| d))
        })
        .map(|c| c.pred)
        .collect();
    Ok(match combine_conjunction(predicates) {
        Some(predicate) => Transformed::yes(LogicalPlan::Filter {
            input: Box::new(p),
            predicate,
        }),
        None => Transformed::no(p),
    })
}
