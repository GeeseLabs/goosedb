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
use std::ops::Range;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::stats::RowEstimate;

use crate::rules::join_reorder::Candidate;
use crate::rules::join_reorder::Context;
use crate::rules::join_reorder::EquiEdge;
use crate::rules::join_reorder::PlanNodes;
use crate::rules::join_reorder::cost::join_domain;
use crate::rules::join_reorder::reorder;
use crate::rules::join_reorder::reorder_component;
use crate::rules::join_reorder::split_reorder_condition;
use crate::support::bindings::column_id;
use crate::support::bindings::for_each_conjunct_ref;
use crate::support::bindings::substitute_by_id;

pub(crate) fn trivial_project_map(
    exprs: &[Expr],
    schema: &Schema,
    input_schema: &Schema,
) -> Option<HashMap<ColumnId, Expr>> {
    if exprs.len() != schema.len() {
        return None;
    }
    let mut map = HashMap::with_capacity(exprs.len());
    for (expr, field) in exprs.iter().zip(&schema.fields) {
        let id = field.column_id();
        if !id.is_bound() {
            return None;
        }
        let in_idx = goose_ir::properties::column_slot(expr, input_schema)?;
        let target = col_ref(input_schema.field(in_idx));
        if map.insert(id, target).is_some() {
            return None;
        }
    }
    Some(map)
}

pub(crate) fn rewrite_with_map(expr: &Expr, remap: &HashMap<ColumnId, Expr>) -> Expr {
    substitute_by_id(expr.clone(), remap)
}

pub(crate) struct Residual {
    pub(crate) node: *const LogicalPlan,
    pub(crate) edge_count: usize,
    pub(crate) subtree_leaves: Range<usize>,
    pub(crate) predicate: Expr,
}

#[derive(Default)]
pub(crate) struct JoinRegion<'a> {
    pub(crate) leaves: Vec<&'a LogicalPlan>,
    pub(crate) on: Vec<(Expr, Expr)>,
    pub(crate) filters: Vec<Residual>,
    pub(crate) aliases: Vec<ColumnId>,
}

impl<'a> JoinRegion<'a> {
    pub(crate) fn collect(
        &mut self,
        plan: &'a LogicalPlan,
        opaque: &PlanNodes,
    ) -> Option<HashMap<ColumnId, Expr>> {
        let node = std::ptr::from_ref(plan);
        if opaque.contains(&node) {
            return None;
        }
        let start = self.leaves.len();
        let (remap, predicate) =
            match plan {
                LogicalPlan::Join {
                    left,
                    right,
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    condition,
                    ..
                } => {
                    let (on, residual) = split_reorder_condition(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                    let mut child = |p: &'a LogicalPlan| {
                        self.collect(p, opaque).unwrap_or_else(|| {
                            self.leaves.push(p);
                            HashMap::new()
                        })
                    };
                    let mut remap = child(left);
                    let right_map = child(right);
                    self.on.extend(on.iter().map(|(l, r)| {
                        (rewrite_with_map(l, &remap), rewrite_with_map(r, &right_map))
                    }));
                    remap.extend(right_map);
                    (remap, residual)
                }
                LogicalPlan::Filter { input, predicate } => {
                    (self.collect(input, opaque)?, Some(predicate.clone()))
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let mapping = trivial_project_map(exprs, schema, &input.schema_ref())?;
                    let child = self.collect(input, opaque)?;
                    // Reserve even names hidden by a later projection. An identity
                    // projection simply forwards the existing key.
                    for (&key, source) in &mapping {
                        if column_id(source) != Some(key) {
                            self.aliases.push(key);
                        }
                    }
                    return Some(
                        mapping
                            .into_iter()
                            .map(|(key, expr)| (key, rewrite_with_map(&expr, &child)))
                            .collect(),
                    );
                }
                _ => return None,
            };
        if let Some(predicate) = predicate {
            self.filters.push(Residual {
                node,
                edge_count: self.on.len(),
                subtree_leaves: start..self.leaves.len(),
                predicate: rewrite_with_map(&predicate, &remap),
            });
        }
        Some(remap)
    }
}

/// Keep leaf order within each search so that masks and tie breaks are stable.
pub(crate) fn components(n: usize, edges: Vec<EquiEdge>) -> Vec<(Vec<usize>, Vec<EquiEdge>)> {
    let mut eq = crate::algebra::EquivClasses::new();
    for i in 0..n {
        eq.add(i);
    }
    for edge in &edges {
        eq.union(edge.left_leaf, edge.right_leaf);
    }
    let mut group = vec![usize::MAX; n];
    let mut result = Vec::new();
    for i in 0..n {
        let root = eq.find(i);
        if group[root] == usize::MAX {
            group[root] = result.len();
            result.push((Vec::new(), Vec::new()));
        }
        group[i] = group[root];
    }
    let mut local = Vec::with_capacity(n);
    for (i, &g) in group.iter().enumerate() {
        local.push(result[g].0.len());
        result[g].0.push(i);
    }
    for mut edge in edges {
        let g = group[edge.left_leaf];
        edge.left_leaf = local[edge.left_leaf];
        edge.right_leaf = local[edge.right_leaf];
        result[g].1.push(edge);
    }
    result
}

pub(crate) fn covered_by(predicate: &Expr, schema: &Schema) -> bool {
    !predicate.any_expr(&mut |e| {
        matches!(e, Expr::Column { id, .. } if !id.is_bound() || schema.index_of_id(*id).is_none())
    })
}

pub(crate) fn single_owner_leaf(expr: &Expr, owners: &HashMap<ColumnId, usize>) -> Option<usize> {
    if let Some(key) = column_id(expr) {
        return owners.get(&key).copied();
    }
    let mut refs = HashSet::new();
    expr.referenced_column_ids(&mut refs);
    let mut refs = refs.iter();
    let owner = owners.get(refs.next()?)?;
    refs.all(|key| owners.get(key) == Some(owner))
        .then_some(*owner)
}

pub(crate) struct Bridge {
    pub(crate) node: *const LogicalPlan,
    pub(crate) refs: HashSet<ColumnId>,
    pub(crate) subtree_leaves: Range<usize>,
}

impl Bridge {
    pub(crate) fn delayed(
        &self,
        candidate: &LogicalPlan,
        leaves: &PlanNodes,
        owners: &HashMap<ColumnId, usize>,
        stats: Option<&dyn StatisticsProvider>,
        ctes: &HashMap<u64, &LogicalPlan>,
    ) -> Result<bool, &'static str> {
        // join_inputs places the residual at the first join covering all its keys.
        let mut at = candidate;
        while let Some(child) = at.children().into_iter().find(|p| {
            let schema = p.schema_ref();
            self.refs
                .iter()
                .all(|&key| schema.index_of_id(key).is_some())
        }) {
            at = child;
        }
        let outside = |key: ColumnId| {
            owners
                .get(&key)
                .is_some_and(|i| !self.subtree_leaves.contains(i))
        };
        if !at
            .schema_ref()
            .fields
            .iter()
            .any(|f| outside(f.column_id()))
        {
            return Ok(false);
        }
        // Check each newly crossed join step. Any one of its equality keys
        // can supply directional evidence, even on just one side.
        let mut pending = vec![at];
        while let Some(node) = pending.pop() {
            if leaves.contains(&std::ptr::from_ref(node)) {
                continue;
            }
            match node {
                LogicalPlan::Filter { input, .. } => pending.push(input),
                LogicalPlan::Join {
                    left,
                    right,
                    condition,
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    ..
                } => {
                    let (on, _) = split_reorder_condition(
                        condition.as_ref(),
                        &left.schema_ref(),
                        &right.schema_ref(),
                    );
                    let external = |e| {
                        single_owner_leaf(e, owners)
                            .is_some_and(|i| !self.subtree_leaves.contains(&i))
                    };
                    if on.iter().any(|(a, b)| external(a) || external(b))
                        && !on.iter().any(|(a, b)| {
                            join_domain(left, a, stats, ctes).is_some()
                                || join_domain(right, b, stats, ctes).is_some()
                        })
                    {
                        return Err("unknown bridge multiplicity");
                    }
                    pending.extend([left.as_ref(), right.as_ref()]);
                }
                _ => {}
            }
        }
        Ok(true)
    }
}

/// Compare a flattened candidate with delayed bridge filters against single-pass
/// opaque baselines (each delayed bridge individually, plus all together).
/// A candidate is eligible to win only when every bridge it delays has a measured
/// known baseline (`protected ∪ {d}`).
pub(crate) fn select_bridges(
    best: Candidate,
    flat: f64,
    mut search: impl FnMut(&PlanNodes) -> Result<Option<(Candidate, f64)>, goose_ir::IrError>,
) -> Result<Option<(Candidate, f64)>, goose_ir::IrError> {
    if best.delayed.is_empty() {
        return Ok(best.unknown.is_empty().then_some((best, flat)));
    }
    let mut trials: Vec<Vec<*const LogicalPlan>> = best.delayed.iter().map(|&b| vec![b]).collect();
    if best.delayed.len() > 1 {
        trials.push(best.delayed.clone());
    }
    let mut known_masks: Vec<Vec<*const LogicalPlan>> = Vec::with_capacity(trials.len());
    let mut candidates: Vec<(Vec<*const LogicalPlan>, Candidate, f64)> =
        Vec::with_capacity(trials.len() + 1);
    if best.unknown.is_empty() {
        candidates.push((Vec::new(), best, flat));
    }
    for mut nodes in trials {
        nodes.sort_unstable();
        let set: PlanNodes = nodes.iter().copied().collect();
        if let Some((candidate, cost)) = search(&set)?
            && candidate.unknown.is_empty()
        {
            known_masks.push(nodes.clone());
            candidates.push((nodes, candidate, cost));
        }
    }
    let mut winner: Option<(Candidate, f64, usize)> = None;
    for (protected, candidate, cost) in candidates {
        let justified = candidate.delayed.iter().all(|&d| {
            let mut key = protected.clone();
            key.push(d);
            key.sort_unstable();
            key.dedup();
            known_masks.contains(&key)
        });
        if !justified {
            continue;
        }
        let count = protected.len();
        if winner
            .as_ref()
            .is_none_or(|(_, price, prot)| cost < *price || (cost == *price && count > *prot))
        {
            winner = Some((candidate, cost, count));
        }
    }
    Ok(winner.map(|(plan, cost, _)| (plan, cost)))
}

/// None records a visited, unchanged leaf. Its original tree remains available.
pub(crate) type VisitedLeaves = HashMap<*const LogicalPlan, Option<LogicalPlan>>;

/// A protected join can contain several independently optimized inputs.
/// Match against the borrowed tree before cloning any of its children.
#[stacksafe::stacksafe]
pub(crate) fn graft_optimized_leaves(
    plan: &LogicalPlan,
    optimized: &VisitedLeaves,
) -> Result<LogicalPlan, goose_ir::IrError> {
    if let Some(replacement) = optimized.get(&std::ptr::from_ref(plan)) {
        return Ok(replacement.as_ref().unwrap_or(plan).clone());
    }
    if optimized.is_empty()
        || !matches!(
            plan,
            LogicalPlan::Join { .. } | LogicalPlan::Filter { .. } | LogicalPlan::Project { .. }
        )
    {
        return Ok(plan.clone());
    }
    plan.with_new_children(
        plan.children()
            .into_iter()
            .map(|p| graft_optimized_leaves(p, optimized))
            .collect::<Result<_, _>>()?,
    )
}

/// Check each boxed child before taking it out of its original allocation.
/// Intermediate joins still get their own search with the same leaf cache.
#[stacksafe::stacksafe]
pub(crate) fn abandon(
    mut plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    visited: &mut VisitedLeaves,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if cx.admission {
        return Ok(Transformed::no(plan));
    }
    let mut transformed = false;
    plan.try_for_each_child_mut(|child| {
        if let Some(cached) = visited.remove(&std::ptr::from_ref(child)) {
            if let Some(replacement) = cached {
                *child = replacement;
                transformed = true;
            }
        } else {
            let result = match child {
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                    ..
                } => reorder_component(child.take(), cx, cte_plans, cte_ests, &[], visited)?,
                LogicalPlan::Filter { .. } | LogicalPlan::Project { .. } => {
                    abandon(child.take(), cx, cte_plans, cte_ests, visited)?
                }
                _ => reorder(child.take(), cx, cte_plans, cte_ests, &[])?,
            };
            transformed |= result.transformed;
            *child = result.data;
        }
        Ok::<_, goose_ir::IrError>(())
    })?;
    Ok(Transformed {
        data: plan,
        transformed,
    })
}

pub(crate) fn is_narrowing_identity_project(
    exprs: &[Expr],
    schema: &Schema,
    input_schema: &Schema,
) -> bool {
    if exprs.len() != schema.len() || schema.len() >= input_schema.len() {
        return false;
    }
    exprs.iter().zip(&schema.fields).all(|(expr, field)| {
        let id = field.column_id();
        id.is_bound()
            && matches!(expr, Expr::Column { id: cid, .. } if *cid == id)
            && input_schema.fields.iter().any(|f| f.id == id)
    })
}

pub(crate) fn same_conjunction(a: &Expr, b: &Expr) -> bool {
    if a == b {
        return true;
    }
    let mut ca = Vec::new();
    let mut cb = Vec::new();
    for_each_conjunct_ref(a, &mut |part| ca.push(part));
    for_each_conjunct_ref(b, &mut |part| cb.push(part));
    if ca.len() != cb.len() {
        return false;
    }
    let mut used = vec![false; cb.len()];
    for ea in ca {
        let Some(pos) = cb
            .iter()
            .enumerate()
            .position(|(i, eb)| !used[i] && ea == *eb)
        else {
            return false;
        };
        used[pos] = true;
    }
    true
}

pub(crate) fn same_conjunction_opt(a: Option<&Expr>, b: Option<&Expr>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(ea), Some(eb)) => same_conjunction(ea, eb),
        _ => false,
    }
}

#[stacksafe::stacksafe]
pub(crate) fn same_join_structure(
    a: &LogicalPlan,
    mut b: &LogicalPlan,
    visited: &VisitedLeaves,
) -> bool {
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = b
    {
        if is_narrowing_identity_project(exprs, schema, &input.schema_ref()) {
            b = input;
        } else {
            break;
        }
    }
    match (a, b) {
        (
            LogicalPlan::Join {
                left: al,
                right: ar,
                kind: ak,
                condition: ac,
                ..
            },
            LogicalPlan::Join {
                left: bl,
                right: br,
                kind: bk,
                condition: bc,
                ..
            },
        ) => {
            ak == bk
                && same_conjunction_opt(ac.as_ref(), bc.as_ref())
                && same_join_structure(al, bl, visited)
                && same_join_structure(ar, br, visited)
        }
        (
            LogicalPlan::Filter {
                input: ai,
                predicate: ap,
            },
            LogicalPlan::Filter {
                input: bi,
                predicate: bp,
            },
        ) => same_conjunction(ap, bp) && same_join_structure(ai, bi, visited),
        _ => {
            let expected = visited
                .get(&std::ptr::from_ref(b))
                .and_then(Option::as_ref)
                .unwrap_or(b);
            a == expected
        }
    }
}

pub(crate) fn same_join_structure_root(
    candidate: &LogicalPlan,
    original: &LogicalPlan,
    visited: &VisitedLeaves,
) -> bool {
    // `region_candidate` wraps the reordered join tree in a single `Project` only when
    // column order or aliases differ from `orig_schema`. Peel that root wrapper if it
    // only projects bare columns with matching bound `ColumnId`s.
    let cand_inner = match candidate {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } if exprs.len() == schema.len()
            && exprs.iter().zip(&schema.fields).all(|(expr, field)| {
                let id = field.column_id();
                id.is_bound() && matches!(expr, Expr::Column { id: cid, .. } if *cid == id)
            }) =>
        {
            input.as_ref()
        }
        other => other,
    };
    same_join_structure(cand_inner, original, visited)
}
