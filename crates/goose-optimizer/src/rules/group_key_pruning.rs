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

//! Functional-dependency-driven `GROUP BY` key pruning.
//!
//! When an `Aggregate` groups by a set of keys that includes columns functionally
//! determined by a proper subset of the remaining group keys (via unique keys,
//! join-propagated functional dependencies, equivalence classes, or constants),
//! moves those redundant columns out of `group_exprs` into `ANY_VALUE(...)`
//! aggregates and wraps the aggregate in a column-restoring `Project` (which
//! `RedundantElimination` folds into any outer `Project`).

use goose_ir::AggFunc;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::is_substitutable_eq_type;

use super::bindings::slot;
use crate::OptimizerRule;
use crate::SUBTREE_PRUNE_GROUP_KEYS;

/// Prune functionally-determined redundant `GROUP BY` keys into `ANY_VALUE(...)`.
pub struct PruneGroupByKeys;

impl OptimizerRule for PruneGroupByKeys {
    fn name(&self) -> &'static str {
        "PruneGroupByKeys"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        self.optimize_with_memo(plan, None, &mut memo)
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
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (res, out_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            ScopeId::EMPTY,
            Some((SUBTREE_PRUNE_GROUP_KEYS, false)),
            PlanFeatures::HAS_AGGREGATE,
            &mut |mut node, node_id, child_ids, memo, scope, env| {
                let LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    schema,
                } = &mut node
                else {
                    return Ok((Transformed::no(node), Some(node_id)));
                };

                if !default_groups.is_empty()
                    || !grouping_sets.is_empty()
                    || group_exprs.len() < 2
                    || schema.len() != group_exprs.len() + aggr_exprs.len()
                {
                    return Ok((Transformed::no(node), Some(node_id)));
                }

                let in_schema = memo.schema_of(child_ids[0]);
                // Map each group expression to its direct substitutable input column slot, if any.
                let group_slots: Vec<Option<usize>> = group_exprs
                    .iter()
                    .map(|e| {
                        let s = slot(e, &in_schema)?;
                        is_substitutable_eq_type(&in_schema.field(s).data_type).then_some(s)
                    })
                    .collect();
                if !group_slots.iter().any(Option::is_some) {
                    return Ok((Transformed::no(node), Some(node_id)));
                }

                let cp = memo.properties_with_env(input, child_ids[0], scope, env);
                let has_duplicate_slot = {
                    let mut seen = Vec::with_capacity(group_slots.len());
                    let mut dup = false;
                    for s in group_slots.iter().flatten() {
                        if seen.contains(s) {
                            dup = true;
                            break;
                        }
                        seen.push(*s);
                    }
                    dup
                };
                if !has_duplicate_slot
                    && cp.functional_deps.is_empty()
                    && cp.equivalences.is_empty()
                    && cp.constants.is_empty()
                    && cp.unique_keys.iter().next().is_none()
                    && !cp.max_rows.is_some_and(|n| n <= 1)
                {
                    return Ok((Transformed::no(node), Some(node_id)));
                }

                // Prefer pruning wider columns first (e.g. strings/decimals before integer keys),
                // breaking ties from right to left so the leftmost key in GROUP BY order survives.
                let mut candidates: Vec<(usize, usize, usize)> = group_slots
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, opt_slot)| {
                        let s = (*opt_slot)?;
                        let width = in_schema.field(s).data_type.nominal_byte_width();
                        Some((idx, s, width))
                    })
                    .collect();
                candidates.sort_unstable_by(|a, b| b.2.cmp(&a.2).then_with(|| b.0.cmp(&a.0)));

                let orig_group_len = group_exprs.len();
                let mut kept = vec![true; orig_group_len];
                let mut kept_count = orig_group_len;
                let mut other_slots = Vec::with_capacity(orig_group_len);

                for (idx, cand_slot, _) in candidates {
                    if kept_count <= 1 {
                        break;
                    }
                    other_slots.clear();
                    for (j, &is_kept) in kept.iter().enumerate() {
                        if is_kept
                            && j != idx
                            && let Some(s) = group_slots[j]
                        {
                            other_slots.push(s);
                        }
                    }
                    if other_slots.contains(&cand_slot)
                        || cp.functionally_determines(&other_slots, cand_slot)
                    {
                        kept[idx] = false;
                        kept_count -= 1;
                    }
                }

                if kept_count == orig_group_len {
                    return Ok((Transformed::no(node), Some(node_id)));
                }

                let orig_schema = schema.clone();
                let orig_aggr_len = aggr_exprs.len();
                let orig_groups = std::mem::take(group_exprs);
                let mut new_group_exprs = Vec::with_capacity(kept_count);
                let mut new_aggr_exprs = std::mem::take(aggr_exprs);
                let mut agg_fields = Vec::with_capacity(orig_schema.len());
                // Maps each original output column index to its position in the rewritten
                // Aggregate.
                let mut orig_to_agg = vec![0usize; orig_schema.len()];

                for (i, expr) in orig_groups.iter().enumerate() {
                    if kept[i] {
                        orig_to_agg[i] = agg_fields.len();
                        new_group_exprs.push(expr.clone());
                        agg_fields.push(orig_schema.field(i).clone());
                    }
                }
                for j in 0..orig_aggr_len {
                    orig_to_agg[orig_group_len + j] = agg_fields.len();
                    agg_fields.push(orig_schema.field(orig_group_len + j).clone());
                }
                for (i, expr) in orig_groups.into_iter().enumerate() {
                    if !kept[i] {
                        let out_field = orig_schema.field(i).clone();
                        orig_to_agg[i] = agg_fields.len();
                        new_aggr_exprs.push(Expr::Aggregate {
                            func: AggFunc::AnyValue,
                            args: vec![expr],
                            distinct: false,
                            ignore_nulls: false,
                            limit: None,
                            filter: None,
                            order_by: vec![],
                            data_type: out_field.data_type.clone(),
                        });
                        agg_fields.push(out_field);
                    }
                }

                let agg_schema = Schema::new(agg_fields);
                let proj_exprs: Vec<Expr> = (0..orig_schema.len())
                    .map(|i| col_ref(agg_schema.field(orig_to_agg[i])))
                    .collect();

                let new_agg = LogicalPlan::Aggregate {
                    input: Box::new(input.take()),
                    group_exprs: new_group_exprs,
                    grouping_sets: Vec::new(),
                    aggr_exprs: new_aggr_exprs,
                    default_groups: Vec::new(),
                    schema: agg_schema,
                };
                let agg_id = memo.intern_with_children(&new_agg, &[child_ids[0]]);
                let proj = LogicalPlan::Project {
                    input: Box::new(new_agg),
                    exprs: proj_exprs,
                    schema: orig_schema,
                };
                let proj_id = memo.intern_with_children(&proj, &[agg_id]);
                Ok((Transformed::yes(proj), Some(proj_id)))
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}
