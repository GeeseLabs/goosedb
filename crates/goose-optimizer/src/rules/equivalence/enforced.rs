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

use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueDomain;
use goose_ir::domain::ValueRange;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::MAX_DOMAIN_RANGES;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;

use super::DirectConsts;
use super::Enforced;
use super::EnforcedState;
use super::ExactDomainMap;
use super::ExactSlotDomain;
use super::ScopeLayer;
use super::classes::VariantFacts;
use super::merge_shifted;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_ENFORCED_BRANCHES;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_ENFORCED_COPY_BYTES;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_ENFORCED_VISITS;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_FILTER_ACC_WORK;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_IMPLIES_CALLS;
#[cfg(feature = "test-utils")]
use super::test_counters::TEST_WIDEN_CALLS;
use crate::algebra::Scope;
use crate::algebra::plan_is_infallible_in_scope_mut;
use crate::algebra::restore_scope;
use crate::rules::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use crate::rules::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use crate::rules::predicate_pushdown::branch_column;
use crate::rules::predicate_pushdown::normalize_predicate;
use crate::rules::predicate_pushdown::predicate_bytes;
use crate::rules::predicate_pushdown::substitute_columns;
use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;
use crate::support::bindings::map_columns;
use crate::support::bindings::positional_key;
use crate::support::bindings::same_physical_expr;
use crate::support::bindings::slot;
use crate::support::offset;

// Each substitution has a size limit. Bound the number of distinct proofs
// across all the resulting conjuncts and branches as well.
const MAX_ENFORCED_VISITS: usize = 512;

impl Enforced {
    pub fn all(checks: impl IntoIterator<Item = Self>) -> Self {
        let mut result = Self::Yes;
        for check in checks {
            match check {
                Self::No => return Self::No,
                Self::Exhausted => result = Self::Exhausted,
                Self::Yes => {}
            }
        }
        result
    }
}

#[derive(Clone, Copy)]
pub(super) struct Proof<'a> {
    pub(super) pred: &'a Expr,
    pub(super) id: u32,
    pub(super) bytes: usize,
}

impl Default for EnforcedState {
    fn default() -> Self {
        Self::new()
    }
}

impl EnforcedState {
    pub fn new() -> Self {
        Self {
            visits_remaining: MAX_ENFORCED_VISITS,
            bytes_remaining: MAX_PROJECTED_PREDICATE_BYTES,
            pred_interner: HashMap::new(),
            memo: HashMap::new(),
        }
    }

    pub(super) fn reserve_copy(&mut self, bytes: usize) -> bool {
        if self.visits_remaining == 0 || bytes > self.bytes_remaining {
            return false;
        }
        self.bytes_remaining -= bytes;
        #[cfg(feature = "test-utils")]
        TEST_ENFORCED_COPY_BYTES.set(TEST_ENFORCED_COPY_BYTES.get() + bytes);
        true
    }

    pub(super) fn substitute<'a>(
        &mut self,
        pred: &Expr,
        replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    ) -> Result<Expr, Enforced> {
        if self.visits_remaining == 0 {
            return Err(Enforced::Exhausted);
        }
        let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
        let mut bytes = self.bytes_remaining;
        let Some(mapped) = substitute_columns(pred, replacement, &mut budget, &mut bytes) else {
            return Err(if bytes == 0 {
                Enforced::Exhausted
            } else {
                Enforced::No
            });
        };
        self.reserve_copy(self.bytes_remaining - bytes);
        Ok(mapped)
    }

    // Only enter here for the initial predicate or after substitution.
    // Pass-through edges reuse the borrowed expression and its ID directly.
    pub(super) fn prove(
        &mut self,
        plan: &LogicalPlan,
        pred: &Expr,
        scope: &mut Scope,
        pending_ctes: &[&[goose_ir::CteDef]],
        cached_scope: Option<&ScopeLayer>,
        active_layer: Option<&ScopeLayer>,
    ) -> Enforced {
        let bytes = predicate_bytes(pred);
        if bytes > MAX_PROJECTED_PREDICATE_BYTES {
            return Enforced::Exhausted;
        }
        let Some(key) = ExprKey::borrowed(pred) else {
            return Enforced::No;
        };
        let id = if let Some(&id) = self.pred_interner.get(&key) {
            id
        } else {
            if !self.reserve_copy(bytes) {
                return Enforced::Exhausted;
            }
            let id = self.pred_interner.len() as u32;
            self.pred_interner.insert(key.into_owned(), id);
            id
        };
        enforced_in_scope(
            plan,
            Proof { pred, id, bytes },
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            self,
        )
    }
    #[cfg(feature = "test-utils")]
    pub fn prove_root(&mut self, plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
        self.prove(plan, pred, scope, &[], None, None)
    }
}

// Predicate pushdown may have translated a bound into a computed expression
// whose domain is no longer visible at the project output.
pub(crate) fn enforced(plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
    EnforcedState::new().prove(plan, pred, scope, &[], None, None)
}

fn branch_matches_pred(pred: &Expr, schema: &Schema, branch: &Schema) -> bool {
    !pred.any_expr(&mut |e| match e {
        Expr::Column { .. } => slot(e, schema).is_none_or(|i| {
            slot(e, branch) != Some(i) || schema.field(i).data_type != branch.field(i).data_type
        }),
        Expr::OuterColumn { .. } => true,
        _ => false,
    })
}

fn leading_column_slot(mut expr: &Expr, schema: &Schema) -> Option<usize> {
    loop {
        match expr {
            Expr::Column { .. } => return slot(expr, schema),
            Expr::UnaryExpr { expr: inner, .. }
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::InList { expr: inner, .. }
            | Expr::Between { expr: inner, .. } => expr = inner,
            Expr::BinaryExpr { left, right, .. } => {
                expr = if matches!(**left, Expr::Literal(_)) {
                    right
                } else {
                    left
                };
            }
            _ => return None,
        }
    }
}

#[stacksafe::stacksafe]
pub(super) fn enforced_in_scope(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    // A traversal only descends through bodies, never into CTE definitions.
    // Each plan node therefore has one lexical scope, whether pending or applied.
    let key = (std::ptr::from_ref(plan) as usize, proof.id);
    if let Some(&result) = state.memo.get(&key) {
        return result;
    }
    if state.visits_remaining == 0 {
        return Enforced::Exhausted;
    }
    state.visits_remaining -= 1;
    #[cfg(feature = "test-utils")]
    TEST_ENFORCED_VISITS.set(TEST_ENFORCED_VISITS.get() + 1);
    let result = check_enforced(
        plan,
        proof,
        scope,
        pending_ctes,
        cached_scope,
        active_layer,
        state,
    );
    state.memo.insert(key, result);
    result
}

/// Recognizes filters whose conjuncts reference computed columns pushed into an
/// `Inner`/`Cross` join's input `Project`s (e.g., `__narrow_or_*` flags produced by
/// `NarrowJoinProject`), preventing `PredicatePushdown` from re-emitting the
/// un-narrowed disjunction on subsequent passes.
fn filter_matches_narrowed_join(
    input: &LogicalPlan,
    conjuncts: &[Expr],
    target_pred: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    state: &mut EnforcedState,
) -> bool {
    let join_node = match input {
        LogicalPlan::Project {
            input: inner,
            exprs,
            ..
        } if exprs.iter().all(|e| matches!(e, Expr::Column { .. })) => inner.as_ref(),
        other => other,
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
        ..
    } = join_node
    else {
        return false;
    };
    let mut defs: HashMap<goose_ir::ColumnId, &Expr> = HashMap::new();
    for side in [left.as_ref(), right.as_ref()] {
        if let LogicalPlan::Project {
            input: child,
            exprs,
            schema: proj_schema,
        } = side
        {
            let child_schema = child.schema_ref();
            for (expr, field) in exprs.iter().zip(&proj_schema.fields) {
                let id = field.column_id();
                if id.is_bound()
                    && !matches!(expr, Expr::Column { .. })
                    && expr_is_infallible(expr, Some(&child_schema))
                {
                    defs.insert(id, expr);
                }
            }
        }
    }
    if defs.is_empty() {
        return false;
    }
    let uses_def =
        |expr: &Expr| expr.any_expr(&mut |e| column_id(e).is_some_and(|id| defs.contains_key(&id)));
    if !conjuncts.iter().any(uses_def) {
        return false;
    }
    let target_parts = split_conjunction(target_pred.clone());
    let Some(target_keys) = target_parts
        .iter()
        .map(|part| ExprKey::with_index(part, index))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let mut available: HashSet<ExprKey> = conjuncts
        .iter()
        .filter_map(|c| ExprKey::with_index(c, index))
        .collect();
    for c in conjuncts {
        if !uses_def(c) {
            continue;
        }
        let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
        let mut exceeded = false;
        let expanded = transform_expr_up(c.clone(), &mut |e| {
            if exceeded {
                return Ok(Transformed::no(e));
            }
            if let Some(id) = column_id(&e)
                && let Some(&replacement) = defs.get(&id)
            {
                let mut added = 0usize;
                replacement.any_expr(&mut |_| {
                    added += 1;
                    added > budget
                });
                if added > budget {
                    exceeded = true;
                    return Ok(Transformed::no(e));
                }
                budget -= added;
                return Ok(Transformed::yes(replacement.clone()));
            }
            Ok(Transformed::no(e))
        });
        if exceeded {
            continue;
        }
        let Ok(expanded) = expanded else {
            continue;
        };
        if !state.reserve_copy(predicate_bytes(&expanded.data)) {
            return false;
        }
        let canonical = crate::rules::canonicalize::canonicalize_expr_with_index(
            expanded.data,
            schema,
            index,
            None,
        )
        .map(|r| r.data)
        .ok();
        let Some(canonical) = canonical else {
            continue;
        };
        for part in split_conjunction(canonical) {
            if let Some(key) = ExprKey::with_index(&part, index) {
                available.insert(key);
            }
        }
    }
    target_keys.iter().all(|k| available.contains(k))
}

fn check_enforced(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    let pred = proof.pred;
    // Substitution can expose constants, double negations and equalities.
    // Check the same form that pushdown stores at the next boundary.
    if matches!(pred, Expr::Literal(ScalarValue::Boolean(true))) {
        return Enforced::Yes;
    }
    let mapped_enforced =
        |input: &LogicalPlan, mapped: Expr, scope: &mut Scope, state: &mut EnforcedState| {
            normalize_predicate(mapped, &input.schema_ref()).map_or(Enforced::No, |norm| {
                // Factoring can expose terms enforced on different join inputs.
                Enforced::all(split_conjunction(norm.data).iter().map(|part| {
                    state.prove(input, part, scope, pending_ctes, cached_scope, active_layer)
                }))
            })
        };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            if same_physical_expr(pred, predicate) && branch_matches_pred(pred, &schema, &schema) {
                return Enforced::Yes;
            }
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let conjuncts = split_conjunction(predicate.clone());
            if matches!(
                pred,
                Expr::BinaryExpr {
                    op: BinaryOp::And,
                    ..
                }
            ) {
                // Factoring after substitution can also expose a conjunction.
                let stored: HashSet<_> = conjuncts
                    .iter()
                    .filter_map(|c| ExprKey::new(c, &schema))
                    .collect();
                if split_conjunction(pred.clone())
                    .iter()
                    .all(|part| ExprKey::new(part, &schema).is_some_and(|k| stored.contains(&k)))
                {
                    return Enforced::Yes;
                }
            } else if let Some(key) = ExprKey::new(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|e| ExprKey::new(e, &schema).as_ref() == Some(&key))
            {
                return Enforced::Yes;
            }
            // Match predicates synthesized in non-canonical order against filters that
            // `Canonicalize` has already reordered/folded so multi-pass pushdown and
            // CTE filter propagation converge without re-emitting equivalent terms.
            let index = SchemaSlotIndex::new(&schema);
            let canon_res = crate::rules::canonicalize::canonicalize_expr_with_index(
                pred.clone(),
                &schema,
                &index,
                None,
            )
            .ok();
            if let Some(ref canon) = canon_res
                && canon.transformed
                && !same_physical_expr(&canon.data, pred)
            {
                if matches!(canon.data, Expr::Literal(ScalarValue::Boolean(true))) {
                    return Enforced::Yes;
                }
                let canon_parts = split_conjunction(canon.data.clone());
                let stored: HashSet<_> = conjuncts
                    .iter()
                    .filter_map(|c| ExprKey::with_index(c, &index))
                    .collect();
                if canon_parts.iter().all(|part| {
                    ExprKey::with_index(part, &index).is_some_and(|k| stored.contains(&k))
                }) {
                    return Enforced::Yes;
                }
                if canon_parts.len() > 1 {
                    let result = Enforced::all(canon_parts.iter().map(|part| {
                        if ExprKey::with_index(part, &index).is_some_and(|k| stored.contains(&k)) {
                            Enforced::Yes
                        } else {
                            state.prove(
                                input,
                                part,
                                scope,
                                pending_ctes,
                                cached_scope,
                                active_layer,
                            )
                        }
                    }));
                    if result == Enforced::Yes {
                        return Enforced::Yes;
                    }
                }
            }
            let target_expr = canon_res.as_ref().map_or(pred, |c| &c.data);
            if filter_matches_narrowed_join(input, &conjuncts, target_expr, &schema, &index, state)
            {
                return Enforced::Yes;
            }
            if let Some(pred_slot) = leading_column_slot(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|c| leading_column_slot(c, &schema) == Some(pred_slot))
                && let Some((target_slot, target_dom)) = ProvenDomain::from_predicate(pred, &schema)
            {
                const MAX_FILTER_ACC_WORK: usize = 4096;
                let mut acc = ExactSlotDomain::default();
                let mut acc_work = 0usize;
                let mut exhausted = false;
                let mut saw = false;
                for c in &conjuncts {
                    if leading_column_slot(c, &schema) != Some(target_slot) {
                        continue;
                    }
                    if let Some((c_slot, c_dom)) = ProvenDomain::from_predicate(c, &schema)
                        && c_slot == target_slot
                    {
                        if c_dom.is_subset_of(&target_dom) {
                            return Enforced::Yes;
                        }
                        if !exhausted {
                            let step = acc
                                .base
                                .as_ref()
                                .map_or(0, |b| b.ranges().len() + c_dom.ranges().len());
                            acc_work = acc_work.saturating_add(step);
                            if acc_work <= MAX_FILTER_ACC_WORK {
                                acc.record_domain(c_dom);
                                saw = true;
                            } else {
                                exhausted = true;
                            }
                        }
                    }
                }
                #[cfg(feature = "test-utils")]
                TEST_FILTER_ACC_WORK.with(|w| w.set(w.get().saturating_add(acc_work)));
                if exhausted {
                    return Enforced::Exhausted;
                }
                if saw {
                    match acc.implies(&target_dom, None) {
                        Some(true) => return Enforced::Yes,
                        None => return Enforced::Exhausted,
                        Some(false) => {}
                    }
                }
            }
            enforced_in_scope(
                input,
                proof,
                scope,
                pending_ctes,
                cached_scope,
                active_layer,
                state,
            )
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            schema,
        } => {
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let norm_pred = positional_key(pred, schema, 0);
            let canon_norm_pred =
                crate::rules::canonicalize::canonicalize_expr(pred.clone(), schema, None)
                    .ok()
                    .filter(|c| c.transformed && !same_physical_expr(&c.data, pred))
                    .and_then(|c| positional_key(&c.data, schema, 0));
            let in_condition = condition.as_ref().is_some_and(|cond| {
                split_conjunction(cond.clone()).iter().any(|e| {
                    let Some(ne) = positional_key(e, schema, 0) else {
                        return false;
                    };
                    let matches_target = |np: &Expr| {
                        if same_physical_expr(&ne, np) {
                            return true;
                        }
                        matches!(
                            (&ne, np),
                            (
                                Expr::BinaryExpr {
                                    left: el,
                                    op: BinaryOp::Eq,
                                    right: er,
                                    ..
                                },
                                Expr::BinaryExpr {
                                    left: pl,
                                    op: BinaryOp::Eq,
                                    right: pr,
                                    ..
                                },
                            ) if same_physical_expr(pl, er) && same_physical_expr(pr, el)
                        )
                    };
                    norm_pred.as_ref().is_some_and(matches_target)
                        || canon_norm_pred.as_ref().is_some_and(matches_target)
                })
            });
            if in_condition {
                return Enforced::Yes;
            }
            let width = left.schema_ref().len();
            let mut result = Enforced::No;
            for (side, input) in [left, right].into_iter().enumerate() {
                if pred.any_expr(&mut |e| {
                    matches!(e, Expr::Column { .. })
                        && slot(e, schema).is_none_or(|i| usize::from(i >= width) != side)
                }) {
                    continue;
                }
                // A proof on either eligible input suffices for an inner join.
                match enforced_in_scope(
                    input,
                    proof,
                    scope,
                    pending_ctes,
                    cached_scope,
                    active_layer,
                    state,
                ) {
                    Enforced::Yes => return Enforced::Yes,
                    Enforced::Exhausted => result = Enforced::Exhausted,
                    Enforced::No => {}
                }
            }
            result
        }
        LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
            ..
        } => enforced_in_scope(
            left,
            proof,
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            state,
        ),
        LogicalPlan::Union { inputs, schema } => {
            if inputs.is_empty() {
                return Enforced::No;
            }
            // A single miss settles the conjunction. Check leaves first so a
            // deep sibling cannot consume the budget before an obvious miss.
            let leaf = |p: &&LogicalPlan| {
                matches!(
                    p,
                    LogicalPlan::TableScan(_)
                        | LogicalPlan::Values { .. }
                        | LogicalPlan::CteRef { .. }
                )
            };
            let branches = inputs
                .iter()
                .filter(leaf)
                .chain(inputs.iter().filter(|p| !leaf(p)));
            for branch in branches {
                #[cfg(feature = "test-utils")]
                TEST_ENFORCED_BRANCHES.set(TEST_ENFORCED_BRANCHES.get() + 1);
                let target = branch.schema_ref();
                let result = if branch_matches_pred(pred, schema, &target) {
                    enforced_in_scope(
                        branch,
                        proof,
                        scope,
                        pending_ctes,
                        cached_scope,
                        active_layer,
                        state,
                    )
                } else {
                    if !state.reserve_copy(proof.bytes) {
                        return Enforced::Exhausted;
                    }
                    let Some(mapped) = map_columns(pred, |c| branch_column(c, schema, &target))
                    else {
                        return Enforced::No;
                    };
                    mapped_enforced(branch, mapped, scope, state)
                };
                if result != Enforced::Yes {
                    return result;
                }
            }
            Enforced::Yes
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Window { input, .. } => enforced_in_scope(
            input,
            proof,
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            state,
        ),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            default_groups,
            schema,
            ..
        } if default_groups.is_empty() && !group_exprs.is_empty() => {
            if plan.is_distinct_aggregate() {
                return enforced_in_scope(
                    input,
                    proof,
                    scope,
                    pending_ctes,
                    cached_scope,
                    active_layer,
                    state,
                );
            }
            let replacement = |c: &Expr| {
                let i = slot(c, schema)?;
                if !grouping_sets.is_empty() && !grouping_sets.iter().all(|s| s.keys.contains(&i)) {
                    return None;
                }
                group_exprs.get(i)
            };
            match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            }
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let replacement = |c: &Expr| exprs.get(slot(c, schema)?);
            let direct = match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            };
            if direct != Enforced::No || !offset::may_invert(pred, schema, exprs) {
                return direct;
            }
            let mut undo = Vec::new();
            if let Some(layer) = cached_scope {
                layer.apply_to(active_layer, scope, &mut undo);
            }
            for ctes in pending_ctes {
                for def in *ctes {
                    let prev = scope.remove(&def.id);
                    undo.push((def.id, prev));
                    let mut props = LogicalProperties::in_scope_mut(&def.plan, scope);
                    props.infallible |= plan_is_infallible_in_scope_mut(&def.plan, scope);
                    scope.insert(def.id, props);
                }
            }
            let input_props = LogicalProperties::in_scope_mut(input, scope);
            let input_schema = input.schema_ref();
            let result = offset::inverse(pred, schema, exprs, input, &input_props).map_or(
                Enforced::No,
                |inv| {
                    if ProvenDomain::from_predicate(&inv, &input_schema).is_some_and(|(s, d)| {
                        input_props
                            .domain(s)
                            .is_some_and(|existing| existing.is_subset_of(&d))
                    }) {
                        Enforced::Yes
                    } else {
                        state.prove(input, &inv, scope, &[], None, None)
                    }
                },
            );
            restore_scope(scope, undo);
            result
        }
        LogicalPlan::WithCtes { ctes, body } => {
            if let Some(layer) = cached_scope
                && pending_ctes.is_empty()
                && layer.matches_ctes(ctes)
            {
                return enforced_in_scope(
                    body,
                    proof,
                    scope,
                    &[],
                    Some(layer),
                    active_layer,
                    state,
                );
            }
            let mut next = Vec::with_capacity(pending_ctes.len() + 1);
            next.extend_from_slice(pending_ctes);
            next.push(ctes.as_slice());
            enforced_in_scope(body, proof, scope, &next, cached_scope, active_layer, state)
        }
        _ => Enforced::No,
    }
}

pub(super) fn in_region(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Filter { .. }
            | LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                ..
            }
    )
}

pub(super) fn is_boundary_node(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Union { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. }
    )
}

pub(super) fn domain_contains_point(domain: &ProvenDomain, pt: &ScalarValue) -> bool {
    let before = DomainCut::Before(pt.clone());
    let after = DomainCut::After(pt.clone());
    domain
        .ranges()
        .binary_search_by(|r| {
            if r.end().cmp_cut(&before).is_le() {
                std::cmp::Ordering::Less
            } else if r.start().cmp_cut(&after).is_ge() {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

fn widen_integer_cut(cut: &DomainCut, dst_dt: &DataType) -> Option<DomainCut> {
    match cut {
        DomainCut::Start => Some(DomainCut::Start),
        DomainCut::End => Some(DomainCut::End),
        DomainCut::Before(v) => Some(DomainCut::Before(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
        DomainCut::After(v) => Some(DomainCut::After(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
    }
}

pub(super) fn widen_integer_domain(d: &ProvenDomain, dst_dt: &DataType) -> Option<ProvenDomain> {
    let mut ranges = Vec::with_capacity(d.ranges().len());
    for r in d.ranges() {
        let lo = widen_integer_cut(r.start(), dst_dt)?;
        let hi = widen_integer_cut(r.end(), dst_dt)?;
        ranges.push(ValueRange::new(lo, hi)?);
    }
    ValueDomain::try_from_parts(dst_dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

impl ExactSlotDomain {
    const MAX_EXCLUDED_LAYERS: usize = 8;

    fn excluded_len(&self) -> usize {
        self.excluded_layers.iter().map(|s| s.len()).sum()
    }

    fn contains_excluded(&self, pt: &ScalarValue) -> bool {
        self.excluded_layers.iter().any(|s| s.contains(pt))
    }

    fn insert_excluded(&mut self, pt: ScalarValue) {
        if self.contains_excluded(&pt) {
            return;
        }
        if let Some(last) = self.excluded_layers.last_mut()
            && Rc::strong_count(last) == 1
        {
            Rc::make_mut(last).insert(pt);
            return;
        }
        if self.excluded_layers.len() < Self::MAX_EXCLUDED_LAYERS {
            let mut set = HashSet::new();
            set.insert(pt);
            self.excluded_layers.push(Rc::new(set));
        } else {
            self.overflow = true;
        }
    }

    fn cost(&self) -> usize {
        self.excluded_len() + self.base.as_ref().map_or(0, |b| b.ranges().len()) + 1
    }

    pub fn record_domain(&mut self, d: ProvenDomain) -> usize {
        if self.overflow {
            return 0;
        }
        let before = self.cost();
        let comp = d.complement();
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            for r in comp.ranges() {
                if let Some(pt) = r.exact_point() {
                    self.insert_excluded(pt.clone());
                    if self.overflow {
                        return 0;
                    }
                }
            }
            if !d.may_be_null() {
                self.excludes_null = true;
            }
            if !d.may_be_nan() {
                self.excludes_nan = true;
            }
            return self.cost().saturating_sub(before);
        }
        // This cache answers exact implication queries. A widened base
        // would lose evidence, so use the bounded fallback on overflow.
        if d.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
            return 0;
        }
        let merged = if let Some(old) = &self.base {
            if old.is_subset_of(&d) {
                return 0;
            }
            old.intersect(&d)
        } else {
            d
        };
        if merged.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
        } else {
            self.base = Some(Rc::new(merged));
        }
        self.cost().saturating_sub(before)
    }

    pub(super) fn implies(
        &self,
        candidate: &ProvenDomain,
        props_domain: Option<&ProvenDomain>,
    ) -> Option<bool> {
        #[cfg(feature = "test-utils")]
        TEST_IMPLIES_CALLS.with(|c| c.set(c.get() + 1));
        if self.overflow {
            return None;
        }
        let dt = candidate.data_type();
        let comp = candidate.complement();
        let null_ok = candidate.may_be_null()
            || self.excludes_null
            || props_domain.is_some_and(|p| !p.may_be_null())
            || self.base.as_ref().is_some_and(|b| !b.may_be_null());
        let nan_ok = candidate.may_be_nan()
            || self.excludes_nan
            || props_domain.is_some_and(|p| !p.may_be_nan())
            || self.base.as_ref().is_some_and(|b| !b.may_be_nan());
        if !null_ok || !nan_ok {
            return Some(false);
        }
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            let all_excluded = comp.ranges().iter().all(|r| {
                r.exact_point().is_some_and(|pt| {
                    self.contains_excluded(pt)
                        || props_domain.is_some_and(|p| !domain_contains_point(p, pt))
                        || self
                            .base
                            .as_ref()
                            .is_some_and(|b| !domain_contains_point(b, pt))
                })
            });
            return Some(all_excluded);
        }
        let gap = match (self.base.as_deref(), props_domain) {
            (Some(b), Some(p)) => b.intersect(p).intersect(&comp),
            (Some(b), None) => b.intersect(&comp),
            (None, Some(p)) => p.intersect(&comp),
            (None, None) => comp,
        };
        let excluded_total = self.excluded_len();
        let ranges_ok = gap
            .ranges()
            .iter()
            .all(|r| r.all_discrete_points(dt, excluded_total, |pt| self.contains_excluded(pt)));
        Some(ranges_ok)
    }

    fn widen_integer(&self, dst_dt: &DataType) -> Option<Self> {
        #[cfg(feature = "test-utils")]
        TEST_WIDEN_CALLS.with(|c| c.set(c.get() + 1));
        let base = match self.base.as_deref() {
            Some(b) => Some(Rc::new(widen_integer_domain(b, dst_dt)?)),
            None => None,
        };
        let total = self.excluded_len();
        let excluded_layers = if total == 0 {
            Vec::new()
        } else {
            let mut widened = HashSet::with_capacity(total);
            for layer in &self.excluded_layers {
                for pt in layer.iter() {
                    widened.insert(ScalarValue::from_integer(pt.as_integer()?, dst_dt).ok()?);
                }
            }
            vec![Rc::new(widened)]
        };
        Some(Self {
            base,
            excluded_layers,
            excludes_null: self.excludes_null,
            excludes_nan: false,
            overflow: self.overflow,
        })
    }
}

impl ExactDomainMap {
    pub fn slot_entry(&self, slot: usize) -> Option<&Rc<ExactSlotDomain>> {
        self.slots.get(&(slot as isize - self.shift))
    }

    pub fn record(&mut self, slot: usize, d: ProvenDomain) {
        let key = slot as isize - self.shift;
        let entry = self.slots.entry(key).or_default();
        self.total_cost += Rc::make_mut(entry).record_domain(d);
    }

    fn collect_multi_domains(predicate: &Expr, schema: &Schema) -> Vec<(usize, ProvenDomain)> {
        let mut out = Vec::new();
        for term in split_conjunction(predicate.clone()) {
            if let Some((i, d)) = ProvenDomain::from_predicate(&term, schema)
                && d.ranges().len() > 1
            {
                out.push((i, d));
            }
        }
        out
    }

    fn absorb_disjoint(&mut self, other: Self, offset: usize) {
        if other.slots.is_empty() {
            return;
        }
        let other_shift = other.shift + offset as isize;
        let delta = other_shift - self.shift;
        self.total_cost += other.total_cost;
        for (k, entry) in other.slots {
            self.slots.insert(k + delta, entry);
        }
    }
}

#[derive(Clone)]
pub(super) struct DeferredList<T> {
    pub(super) shift: isize,
    pub(super) items: Vec<(isize, T)>,
}

impl<T> Default for DeferredList<T> {
    fn default() -> Self {
        Self {
            shift: 0,
            items: Vec::new(),
        }
    }
}

impl<T> DeferredList<T> {
    pub(super) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub(super) fn push(&mut self, slot: usize, item: T) {
        self.items.push((slot as isize - self.shift, item));
    }

    pub(super) fn extend_unshifted(&mut self, iter: impl IntoIterator<Item = (usize, T)>) {
        for (slot, item) in iter {
            self.push(slot, item);
        }
    }

    pub(super) fn merge_disjoint(mut left: Self, right: Self, lw: usize) -> Self {
        merge_shifted(
            &mut left.items,
            &mut left.shift,
            right.items,
            right.shift,
            lw,
            |(s, v), d| (s + d, v),
        );
        left
    }

    pub(super) fn drain_resolved(&mut self) -> impl Iterator<Item = (usize, T)> + '_ {
        let shift = self.shift;
        self.shift = 0;
        self.items
            .drain(..)
            .map(move |(s, v)| ((s + shift) as usize, v))
    }
}

#[derive(Clone, Default)]
pub(super) struct EnforcedFacts {
    pub(super) has_any_filter: bool,
    pub(super) opaque: Option<Rc<Vec<bool>>>,
    pub(super) exact: Option<Rc<ExactDomainMap>>,
    // Accumulated while deferred inside a region so `Rc<ExactDomainMap>` cached in `PropArena`
    // is never deep-cloned before `arena.truncate(mark)` releases its references.
    pub(super) deferred_bases: DeferredList<Rc<ExactDomainMap>>,
    pub(super) pending: DeferredList<ProvenDomain>,
}

impl EnforcedFacts {
    pub(super) fn flush(&mut self) {
        if self.deferred_bases.is_empty() && self.pending.is_empty() {
            return;
        }
        let mut bases: Vec<(usize, Rc<ExactDomainMap>)> =
            self.deferred_bases.drain_resolved().collect();
        if let Some(base) = self.exact.take() {
            bases.push((0, base));
        }
        let mut map = if bases.is_empty() {
            ExactDomainMap::default()
        } else {
            let best_idx = bases
                .iter()
                .enumerate()
                .max_by_key(|(_, (_, m))| m.total_cost)
                .map(|(i, _)| i)
                .unwrap_or(0);
            let (best_off, best_rc) = bases.swap_remove(best_idx);
            let mut primary = Rc::unwrap_or_clone(best_rc);
            primary.shift += best_off as isize;
            for (off, rc) in bases {
                primary.absorb_disjoint(Rc::unwrap_or_clone(rc), off);
            }
            primary
        };
        for (slot, d) in self.pending.drain_resolved() {
            map.record(slot, d);
        }
        self.exact = (!map.slots.is_empty()).then(|| Rc::new(map));
    }
}

/// Flat arena storing cached properties ONLY for boundary nodes (None for in-region Filter/Join
/// nodes) so deep chains neither retain duplicate copies nor recurse on drop.
pub(super) struct PropEntry {
    pub(super) props: Option<Rc<LogicalProperties>>,
    pub(super) cte_scope: Option<Rc<ScopeLayer>>,
    pub(super) variant_facts: Option<Rc<VariantFacts>>,
    pub(super) enforced: EnforcedFacts,
    pub(super) children: Vec<Option<usize>>,
}

#[derive(Default)]
pub(super) struct PropArena {
    pub(super) entries: Vec<PropEntry>,
}

impl PropArena {
    pub(super) fn push(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        children: Vec<Option<usize>>,
    ) -> usize {
        self.push_full(props, None, None, EnforcedFacts::default(), children)
    }

    pub(super) fn push_full(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        cte_scope: Option<Rc<ScopeLayer>>,
        variant_facts: Option<Rc<VariantFacts>>,
        enforced: EnforcedFacts,
        children: Vec<Option<usize>>,
    ) -> usize {
        let id = self.entries.len();
        self.entries.push(PropEntry {
            props,
            cte_scope,
            variant_facts,
            enforced,
            children,
        });
        id
    }

    pub(super) fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }
}

#[derive(Clone, Copy)]
pub(super) struct PropView<'a> {
    pub(super) arena: &'a PropArena,
    pub(super) node: Option<usize>,
}

impl<'a> PropView<'a> {
    pub(super) fn root(arena: &'a PropArena, node: Option<usize>) -> Self {
        Self { arena, node }
    }

    pub(super) fn empty(arena: &'a PropArena) -> Self {
        Self::root(arena, None)
    }

    pub(super) fn entry(&self) -> Option<&'a PropEntry> {
        self.node.and_then(|id| self.arena.entries.get(id))
    }

    pub(super) fn props(&self) -> Option<&'a LogicalProperties> {
        self.entry().and_then(|e| e.props.as_deref())
    }

    pub(super) fn schema(&self) -> Option<&'a Schema> {
        self.props()?.schema.as_deref()
    }

    pub(super) fn cte_scope(&self) -> Option<Rc<ScopeLayer>> {
        self.entry()
            .and_then(|e| e.cte_scope.as_ref().map(Rc::clone))
    }

    pub(super) fn variant_facts(&self) -> Option<&'a VariantFacts> {
        self.entry().and_then(|e| e.variant_facts.as_deref())
    }

    pub(super) fn slot_opaque(&self, slot: usize) -> Option<bool> {
        let entry = self.entry()?;
        entry.props.as_ref()?;
        Some(
            entry
                .enforced
                .opaque
                .as_deref()
                .and_then(|v| v.get(slot).copied())
                .unwrap_or(false),
        )
    }

    pub(super) fn exact_domains(&self) -> Option<&'a ExactDomainMap> {
        self.entry().and_then(|e| e.enforced.exact.as_deref())
    }

    pub(super) fn child(&self, index: usize) -> Self {
        let child_node = self
            .entry()
            .and_then(|e| e.children.get(index).copied().flatten());
        Self {
            arena: self.arena,
            node: child_node,
        }
    }
}

pub(super) struct PropagateOut {
    pub(super) plan: Transformed<LogicalPlan>,
    pub(super) safe: bool,
    pub(super) props: LogicalProperties,
    pub(super) schema: Arc<Schema>,
    pub(super) cache_id: Option<usize>,
    pub(super) variant_facts: VariantFacts,
    pub(super) cte_scope: Option<Rc<ScopeLayer>>,
    pub(super) enforced: EnforcedFacts,
    pub(super) direct_consts: DirectConsts,
}

fn concat_opaque(
    lo: Option<Rc<Vec<bool>>>,
    ro: Option<Rc<Vec<bool>>>,
    lw: usize,
    rw: usize,
) -> Option<Rc<Vec<bool>>> {
    match (lo, ro) {
        (None, None) => None,
        (lo, ro) => {
            let mut out = vec![false; lw + rw];
            if let Some(lv) = lo {
                for (dst, &src) in out[..lw].iter_mut().zip(lv.iter()) {
                    *dst = src;
                }
            }
            if let Some(rv) = ro {
                for (dst, &src) in out[lw..].iter_mut().zip(rv.iter()) {
                    *dst = src;
                }
            }
            Some(Rc::new(out))
        }
    }
}

pub(super) fn derive_enforced_state(
    plan: &LogicalPlan,
    child_states: Vec<EnforcedFacts>,
    child_schemas: &[Arc<Schema>],
    out_schema: &Schema,
    defer: bool,
) -> EnforcedFacts {
    match plan {
        LogicalPlan::Filter { predicate, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            st.has_any_filter = true;
            st.pending
                .extend_unshifted(ExactDomainMap::collect_multi_domains(predicate, out_schema));
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            ..
        } => {
            let mut iter = child_states.into_iter();
            let mut left = iter.next().unwrap_or_default();
            let mut right = iter.next().unwrap_or_default();
            let any_f = left.has_any_filter || right.has_any_filter || condition.is_some();
            let lw = child_schemas.first().map_or(0, |s| s.len());
            let rw = child_schemas.get(1).map_or(0, |s| s.len());
            let opaque = concat_opaque(left.opaque, right.opaque, lw, rw);
            if let Some(lb) = left.exact.take() {
                left.deferred_bases.push(0, lb);
            }
            if let Some(rb) = right.exact.take() {
                right.deferred_bases.push(0, rb);
            }
            let deferred_bases =
                DeferredList::merge_disjoint(left.deferred_bases, right.deferred_bases, lw);
            let mut pending = DeferredList::merge_disjoint(left.pending, right.pending, lw);
            if let Some(c) = condition {
                pending.extend_unshifted(ExactDomainMap::collect_multi_domains(c, out_schema));
            }
            let mut st = EnforcedFacts {
                has_any_filter: any_f,
                opaque,
                exact: None,
                deferred_bases,
                pending,
            };
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Sort { .. } | LogicalPlan::Limit { .. } | LogicalPlan::Window { .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if default_groups.is_empty()
            && grouping_sets.is_empty()
            && aggr_exprs.is_empty()
            && !group_exprs.is_empty()
            && group_exprs.len() == out_schema.len()
            && child_schemas.first().is_some_and(|src| {
                src.len() == out_schema.len()
                    && group_exprs.iter().zip(&out_schema.fields).enumerate().all(
                        |(i, (expr, of))| {
                            slot(expr, src) == Some(i) && src.field(i).data_type == of.data_type
                        },
                    )
            }) =>
        {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Project { exprs, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !st.has_any_filter {
                return EnforcedFacts::default();
            }
            st.flush();
            let src_schema = child_schemas.first().map(Arc::as_ref);
            let mut mapped_src = Vec::with_capacity(exprs.len());
            for (idx, expr) in exprs.iter().enumerate() {
                let out_field = out_schema.fields.get(idx);
                let mapping = if matches!(expr, Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(expr, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && sf.data_type == of.data_type
                {
                    Some((src, false))
                } else if let Expr::Cast {
                    expr: cast_in,
                    data_type: cast_dt,
                } = expr
                    && matches!(cast_in.as_ref(), Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(cast_in, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && *cast_dt == of.data_type
                    && sf.data_type.is_integer()
                    && of.data_type.is_integer()
                    && sf.data_type.widens_to(&of.data_type)
                {
                    Some((src, true))
                } else {
                    None
                };
                mapped_src.push(mapping);
            }
            let old_map = st.exact.as_deref();
            let mut widened_cache =
                HashMap::<(usize, DataType), Option<Rc<ExactSlotDomain>>>::new();
            let mut new_slots = HashMap::<isize, Rc<ExactSlotDomain>>::new();
            let mut new_cost = 0usize;
            let mut out_opaque = Vec::with_capacity(exprs.len());
            let mut any_opaque = false;
            for (idx, mapping) in mapped_src.into_iter().enumerate() {
                let is_opaque = if let Some((src, is_widen)) = mapping {
                    let op = is_widen
                        || st
                            .opaque
                            .as_deref()
                            .and_then(|v| v.get(src).copied())
                            .unwrap_or(false);
                    if let Some(old) = old_map
                        && let Some(dom) = old.slots.get(&(src as isize - old.shift))
                    {
                        if is_widen {
                            let dst_dt = out_schema.field(idx).data_type.clone();
                            let widened = widened_cache
                                .entry((Rc::as_ptr(dom) as usize, dst_dt.clone()))
                                .or_insert_with(|| dom.widen_integer(&dst_dt).map(Rc::new))
                                .clone();
                            if let Some(w) = widened {
                                new_cost = new_cost.saturating_add(w.cost());
                                new_slots.insert(idx as isize, w);
                            }
                        } else {
                            new_cost = new_cost.saturating_add(dom.cost());
                            new_slots.insert(idx as isize, Rc::clone(dom));
                        }
                    }
                    op
                } else {
                    true
                };
                any_opaque |= is_opaque;
                out_opaque.push(is_opaque);
            }
            let exact = (!new_slots.is_empty()).then(|| {
                Rc::new(ExactDomainMap {
                    shift: 0,
                    total_cost: new_cost,
                    slots: new_slots,
                })
            });
            EnforcedFacts {
                has_any_filter: true,
                opaque: any_opaque.then(|| Rc::new(out_opaque)),
                exact,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        LogicalPlan::Aggregate { .. } | LogicalPlan::Union { .. } => {
            let any_f = child_states.iter().any(|s| s.has_any_filter);
            let all_opaque = any_f.then(|| Rc::new(vec![true; out_schema.len()]));
            EnforcedFacts {
                has_any_filter: any_f,
                opaque: all_opaque,
                exact: None,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        _ => EnforcedFacts::default(),
    }
}
