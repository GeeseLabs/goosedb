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

//! Linear top-down [`ColumnDemand`] pre-pass over [`LogicalPlan`] and [`PlanMemo`].
//!
//! Computes the exact set of output slots required from every `(PlanId, ScopeId)`
//! node—merging demands across all consumers of shared `WithCtes` definitions—so
//! `PlanSizer` and [`crate::planner::search::PhysicalSearchEngine`] price
//! joins, exchanges, and broadcasts using true post-pruning row widths instead of
//! inflated unpruned join schemas.

use std::collections::HashMap;

use goose_ir::Expr;
use goose_ir::JoinKind;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;

/// Top-down demanded output slots for every `(PlanId, ScopeId)` in a query plan.
#[derive(Clone, Debug, Default)]
pub struct ColumnDemand {
    /// Demanded output slot bitmask (`slots.len() == schema.len()`) per `(PlanId, ScopeId)`.
    slots: HashMap<(PlanId, ScopeId), Vec<bool>>,
    /// Merged demanded output slot bitmask per `PlanId` across scopes (for scope-agnostic
    /// `PlanSizer` lookups).
    by_plan: HashMap<PlanId, Vec<bool>>,
}

impl ColumnDemand {
    /// Analyze `root` top-down once and record demanded output slots for all subtrees.
    pub fn analyze(root: &LogicalPlan, memo: &mut PlanMemo) -> Self {
        let mut demand = Self::default();
        let root_schema = root.schema_ref();
        let all = vec![true; root_schema.len()];
        let mut cte_demands: HashMap<(PlanId, ScopeId, u64), Vec<bool>> = HashMap::new();
        demand.visit(root, ScopeId::EMPTY, &all, memo, &mut cte_demands);
        demand
    }

    /// Demanded output slot bitmask for `(plan_id, scope)`.
    pub fn demanded_slots(&self, plan_id: PlanId, scope: ScopeId) -> Option<&[bool]> {
        self.slots
            .get(&(plan_id, scope))
            .or_else(|| self.by_plan.get(&plan_id))
            .map(Vec::as_slice)
    }

    /// Nominal row byte width of only the demanded output columns of `(plan_id, scope)`.
    pub fn demanded_row_bytes(
        &self,
        plan_id: PlanId,
        scope: ScopeId,
        schema: &Schema,
    ) -> Option<usize> {
        let mask = self.demanded_slots(plan_id, scope)?;
        if mask.len() != schema.len() {
            return None;
        }
        let bytes: usize = schema
            .fields
            .iter()
            .zip(mask)
            .filter(|(_, kept)| **kept)
            .map(|(f, _)| f.data_type.nominal_byte_width())
            .sum();
        Some(bytes)
    }

    /// Demanded `(left_slots, right_slots)` output projection for a `LogicalPlan::Join`,
    /// returning `None` when all output columns are demanded (no pruning needed).
    #[cfg(feature = "test-utils")]
    pub fn join_output_projection(
        &self,
        join_plan: &LogicalPlan,
        plan_id: PlanId,
        scope: ScopeId,
    ) -> Option<(Vec<usize>, Vec<usize>)> {
        let LogicalPlan::Join {
            left,
            right,
            schema,
            ..
        } = join_plan
        else {
            return None;
        };
        let mask = self.demanded_slots(plan_id, scope)?;
        if mask.len() != schema.len() || mask.iter().all(|&k| k) {
            return None;
        }
        let left_width = left.schema_ref().len();
        let right_width = right.schema_ref().len();
        if schema.len() != left_width + right_width {
            // Semi / anti / mark-in joins do not expose full right-side payload columns.
            return None;
        }
        let mut left_slots = Vec::new();
        let mut right_slots = Vec::new();
        for (idx, &kept) in mask.iter().enumerate() {
            if kept {
                if idx < left_width {
                    left_slots.push(idx);
                } else {
                    right_slots.push(idx - left_width);
                }
            }
        }
        Some((left_slots, right_slots))
    }

    fn record_mask(&mut self, plan_id: PlanId, scope: ScopeId, incoming: &[bool]) {
        let entry = self
            .slots
            .entry((plan_id, scope))
            .or_insert_with(|| vec![false; incoming.len()]);
        if entry.len() == incoming.len() {
            for (dst, &src) in entry.iter_mut().zip(incoming) {
                *dst |= src;
            }
        }
        let by_plan = self
            .by_plan
            .entry(plan_id)
            .or_insert_with(|| vec![false; incoming.len()]);
        if by_plan.len() == incoming.len() {
            for (dst, &src) in by_plan.iter_mut().zip(incoming) {
                *dst |= src;
            }
        }
    }

    #[stacksafe::stacksafe]
    fn visit(
        &mut self,
        plan: &LogicalPlan,
        scope: ScopeId,
        required: &[bool],
        memo: &mut PlanMemo,
        cte_demands: &mut HashMap<(PlanId, ScopeId, u64), Vec<bool>>,
    ) {
        let plan_id = memo.intern(plan);
        self.record_mask(plan_id, scope, required);

        match plan {
            LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } => {}
            LogicalPlan::CteRef { id, .. } => {
                // Record demanded slots under the resolved binding definition for this CTE.
                if let Some((def_plan_id, def_scope)) = memo.resolve_cte(scope, *id) {
                    let entry = cte_demands
                        .entry((def_plan_id, def_scope, *id))
                        .or_insert_with(|| vec![false; required.len()]);
                    if entry.len() == required.len() {
                        for (dst, &src) in entry.iter_mut().zip(required) {
                            *dst |= src;
                        }
                    }
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                let in_schema = input.schema_ref();
                let mut child_req = resize_mask(required, in_schema.len());
                mark_expr_columns(predicate, &in_schema, &mut child_req);
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let in_schema = input.schema_ref();
                let mut child_req = vec![false; in_schema.len()];
                for (i, expr) in exprs.iter().enumerate() {
                    let needed = required.get(i).copied().unwrap_or(true);
                    let fallible = !goose_function::expr_is_infallible(expr, Some(&in_schema));
                    if needed || fallible {
                        mark_expr_columns(expr, &in_schema, &mut child_req);
                    }
                }
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                ..
            } => {
                let in_schema = input.schema_ref();
                let mut child_req = vec![false; in_schema.len()];
                for expr in group_exprs.iter().chain(aggr_exprs.iter()) {
                    mark_expr_columns(expr, &in_schema, &mut child_req);
                }
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => {
                let l_schema = left.schema_ref();
                let r_schema = right.schema_ref();
                let l_len = l_schema.len();
                let r_len = r_schema.len();
                let mut l_req = vec![false; l_len];
                let mut r_req = vec![false; r_len];

                // Propagate demanded output slots back to left and right sides.
                if schema.len() == l_len + r_len {
                    for (idx, &kept) in required.iter().enumerate() {
                        if kept {
                            if idx < l_len {
                                l_req[idx] = true;
                            } else if idx - l_len < r_len {
                                r_req[idx - l_len] = true;
                            }
                        }
                    }
                } else {
                    // Semi / anti / mark-in: output starts with left columns.
                    for (idx, &kept) in required.iter().take(l_len).enumerate() {
                        if kept {
                            l_req[idx] = true;
                        }
                    }
                }

                // Join predicate, MarkIn keys, and ASOF time keys are always required.
                let merged = l_schema.merge(&r_schema);
                let mut mark_join_expr = |expr: &Expr| {
                    let mut combined = vec![false; l_len + r_len];
                    mark_expr_columns(expr, &merged, &mut combined);
                    for i in 0..l_len {
                        l_req[i] |= combined[i];
                    }
                    for j in 0..r_len {
                        r_req[j] |= combined[l_len + j];
                    }
                };
                if let Some(cond) = condition {
                    mark_join_expr(cond);
                }
                match kind {
                    JoinKind::MarkIn(spec) => {
                        mark_expr_columns(&spec.left_expr, &l_schema, &mut l_req);
                        mark_expr_columns(&spec.right_expr, &r_schema, &mut r_req);
                    }
                    JoinKind::Asof(asof) => {
                        mark_expr_columns(&asof.left_time, &l_schema, &mut l_req);
                        mark_expr_columns(&asof.right_time, &r_schema, &mut r_req);
                    }
                    JoinKind::Regular(_) => {}
                }

                self.visit(left, scope, &l_req, memo, cte_demands);
                self.visit(right, scope, &r_req, memo, cte_demands);
            }
            LogicalPlan::Sort { input, exprs } => {
                let in_schema = input.schema_ref();
                let mut child_req = resize_mask(required, in_schema.len());
                for s in exprs {
                    mark_expr_columns(&s.expr, &in_schema, &mut child_req);
                }
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Limit { input, .. } => {
                let in_schema = input.schema_ref();
                let child_req = resize_mask(required, in_schema.len());
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Union { inputs, .. } => {
                for branch in inputs {
                    let b_schema = branch.schema_ref();
                    let b_req = resize_mask(required, b_schema.len());
                    self.visit(branch, scope, &b_req, memo, cte_demands);
                }
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                ..
            } => {
                let in_schema = input.schema_ref();
                let mut child_req = resize_mask(required, in_schema.len());
                for w in window_exprs {
                    for e in &w.args {
                        mark_expr_columns(e, &in_schema, &mut child_req);
                    }
                    for e in &w.partition_by {
                        mark_expr_columns(e, &in_schema, &mut child_req);
                    }
                    for s in &w.order_by {
                        mark_expr_columns(&s.expr, &in_schema, &mut child_req);
                    }
                    if let Some(f) = &w.filter {
                        mark_expr_columns(f, &in_schema, &mut child_req);
                    }
                }
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                ..
            } => {
                let in_schema = input.schema_ref();
                let mut child_req = resize_mask(required, in_schema.len());
                for e in exprs {
                    mark_expr_columns(e, &in_schema, &mut child_req);
                }
                if let Some(o) = outer_on {
                    mark_expr_columns(o, &in_schema, &mut child_req);
                }
                self.visit(input, scope, &child_req, memo, cte_demands);
            }
            LogicalPlan::WithCtes { ctes, body } => {
                // Build lexical scopes identically to `PhysicalSearchEngine::search_with_ctes`.
                let mut def_scopes = Vec::with_capacity(ctes.len());
                let mut active_scope = scope;
                for cte in ctes {
                    let def_plan_id = memo.intern(&cte.plan);
                    let def_scope = active_scope;
                    active_scope = memo.extend_scope(active_scope, cte.id, def_plan_id, def_scope);
                    def_scopes.push((def_plan_id, def_scope, cte));
                }
                // Analyze body first so all consumer CteRefs populate `cte_demands`.
                self.visit(body, active_scope, required, memo, cte_demands);
                // Walk CTE definitions in reverse topological order so downstream CTEs
                // propagate their column demands into earlier CTE definitions.
                for (def_plan_id, def_scope, cte) in def_scopes.into_iter().rev() {
                    let def_len = cte.plan.schema_ref().len();
                    let mask = cte_demands
                        .remove(&(def_plan_id, def_scope, cte.id))
                        .unwrap_or_else(|| vec![true; def_len]);
                    let def_req = resize_mask(&mask, def_len);
                    self.visit(&cte.plan, def_scope, &def_req, memo, cte_demands);
                }
            }
        }
    }
}

fn resize_mask(mask: &[bool], len: usize) -> Vec<bool> {
    let mut out = vec![false; len];
    for (dst, &src) in out.iter_mut().zip(mask.iter()) {
        *dst = src;
    }
    out
}

fn mark_expr_columns(expr: &Expr, schema: &Schema, out: &mut [bool]) {
    expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
            && let Some(slot) = schema.resolve_column(*id, qualifier.as_deref(), name)
            && slot < out.len()
        {
            out[slot] = true;
        }
        false
    });
}
