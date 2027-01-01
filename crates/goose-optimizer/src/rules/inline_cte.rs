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

//! A single use stays inline so ordinary predicate and projection pushdown can cross it.
//! Repeated uses of a filtered scan stay shared when buffering it once costs less.

use std::collections::HashMap;

use goose_function::expr_is_infallible;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::stats::sharing;
use goose_ir::stats::sharing::ConsumerRead;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use crate::OptimizerRule;

/// Given a definition, its consumers can also occur in expression subqueries.
#[stacksafe::stacksafe]
pub(crate) fn contains_cte(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. }
    ) || plan.children().into_iter().any(contains_cte)
}

pub(crate) fn wrap_or_merge_ctes(mut plan: LogicalPlan, new_defs: Vec<CteDef>) -> LogicalPlan {
    if let LogicalPlan::WithCtes { ctes, .. } = &mut plan {
        ctes.extend(new_defs);
        *ctes = topo_sort_ctes(std::mem::take(ctes));
        plan
    } else {
        LogicalPlan::WithCtes {
            ctes: topo_sort_ctes(new_defs),
            body: Box::new(plan),
        }
    }
}

#[stacksafe::stacksafe]
fn collect_refs(plan: &LogicalPlan, out: &mut std::collections::HashSet<u64>) {
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            out.insert(*id);
        }
        _ => {
            plan.visit_direct_subqueries(&mut |sub| collect_refs(sub, out));
            for child in plan.children() {
                collect_refs(child, out);
            }
        }
    }
}

/// Topologically sort CTE definitions so every referenced CTE appears before its dependents,
/// inspecting both relational children and nested expression subqueries.
pub(crate) fn topo_sort_ctes(ctes: Vec<CteDef>) -> Vec<CteDef> {
    if ctes.len() <= 1 {
        return ctes;
    }
    let by_id: HashMap<u64, usize> = ctes.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
    let mut visited = vec![false; ctes.len()];
    let mut order = Vec::with_capacity(ctes.len());
    fn dfs(
        idx: usize,
        ctes: &[CteDef],
        by_id: &HashMap<u64, usize>,
        visited: &mut [bool],
        order: &mut Vec<usize>,
    ) {
        if visited[idx] {
            return;
        }
        visited[idx] = true;
        let mut refs = std::collections::HashSet::new();
        collect_refs(&ctes[idx].plan, &mut refs);
        let mut dep_idxs: Vec<usize> = refs
            .into_iter()
            .filter_map(|id| by_id.get(&id).copied())
            .collect();
        dep_idxs.sort_unstable();
        for dep in dep_idxs {
            dfs(dep, ctes, by_id, visited, order);
        }
        order.push(idx);
    }
    for i in 0..ctes.len() {
        dfs(i, &ctes, &by_id, &mut visited, &mut order);
    }
    let mut slots: Vec<Option<CteDef>> = ctes.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| slots[i].take()).collect()
}

/// Both extraction and repeated inlining must agree on which filters pay
/// for buffering. Simple tests of scan columns can repeat at each consumer.
pub(crate) fn has_computed_filter_expr(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| match node {
        Expr::Column { .. } | Expr::Literal(_) | Expr::IsNull(_) | Expr::IsNotNull(_) => false,
        Expr::BinaryExpr { op, .. } => {
            !(op.is_logical() || op.is_comparison() || op.is_distinct_comparison())
        }
        _ => true,
    })
}

fn is_inlineable_scan(mut plan: &LogicalPlan, allow_registry: bool) -> bool {
    let safe_expr = |e: &Expr, schema: &goose_ir::Schema| {
        e.is_deterministic_scalar()
            && if allow_registry {
                expr_is_infallible(e, Some(schema))
            } else {
                crate::algebra::expr_is_structurally_infallible(e)
            }
    };
    loop {
        match plan {
            LogicalPlan::TableScan(scan) => {
                return scan.limit.is_none()
                    && scan
                        .filters
                        .iter()
                        .all(|e| safe_expr(e, &scan.schema) && !has_computed_filter_expr(e));
            }
            LogicalPlan::Filter { input, predicate }
                if safe_expr(predicate, &input.schema_ref())
                    && !has_computed_filter_expr(predicate) =>
            {
                plan = input
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let source = input.schema_ref();
                if exprs.iter().all(|e| safe_expr(e, &source)) {
                    plan = input;
                } else {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

fn replace_cte_refs_in_expr(
    expr: Expr,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(expr));
    }
    transform_expr_up(expr, &mut |mut node| {
        if let Some(sub) = node.subquery_plan_mut() {
            let r = replace_cte_refs(sub.take(), inlined)?;
            *sub = r.data;
            return Ok(Transformed {
                data: node,
                transformed: r.transformed,
            });
        }
        Ok(Transformed::no(node))
    })
}

fn rebind_inlined_expr(
    expr: &mut Expr,
    bindings: &HashMap<goose_ir::ColumnId, (goose_ir::ColumnId, Option<String>)>,
) {
    crate::support::bindings::rebind_expr_ids(expr, |id| {
        bindings
            .get(&id)
            .map(|(new_id, new_qual)| (*new_id, Some(new_qual.clone())))
    });
}

#[stacksafe::stacksafe]
fn rebind_inlined_scan_inner(
    plan: &mut LogicalPlan,
    source: &Schema,
    bindings: &HashMap<goose_ir::ColumnId, (goose_ir::ColumnId, Option<String>)>,
) -> bool {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            if predicate.contains_subquery() || !rebind_inlined_scan_inner(input, source, bindings)
            {
                return false;
            }
            rebind_inlined_expr(predicate, bindings);
            true
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if *schema != *source || exprs.len() != schema.len() {
                return false;
            }
            let input_schema = input.schema_ref().into_owned();
            if exprs.len() <= input_schema.len() {
                let mut inner_bindings = HashMap::with_capacity(exprs.len());
                let mut identity_pass = true;
                let mut next = 0;
                for (expr, out_field) in exprs.iter().zip(&schema.fields) {
                    let Some(in_slot) = goose_ir::properties::column_slot(expr, &input_schema)
                    else {
                        identity_pass = false;
                        break;
                    };
                    let in_field = input_schema.field(in_slot);
                    let Some(target_binding) = bindings.get(&out_field.column_id()) else {
                        identity_pass = false;
                        break;
                    };
                    if in_slot < next
                        || in_field.name != out_field.name
                        || in_field.data_type != out_field.data_type
                        || in_field.nullable != out_field.nullable
                        || !in_field.column_id().is_bound()
                        || inner_bindings
                            .insert(in_field.column_id(), target_binding.clone())
                            .is_some()
                    {
                        identity_pass = false;
                        break;
                    }
                    next = in_slot + 1;
                }
                if identity_pass && rebind_inlined_scan_inner(input, &input_schema, &inner_bindings)
                {
                    for expr in exprs.iter_mut() {
                        rebind_inlined_expr(expr, &inner_bindings);
                    }
                    for field in &mut schema.fields {
                        if let Some((new_id, new_qual)) = bindings.get(&field.column_id()) {
                            field.id = *new_id;
                            field.qualifier = new_qual.clone();
                        }
                    }
                    return true;
                }
            }
            false
        }
        LogicalPlan::TableScan(scan) => {
            if scan.projected_schema() != *source
                || scan.filters.iter().any(Expr::contains_subquery)
                || scan.schema.fields.iter().any(|f| !f.column_id().is_bound())
            {
                return false;
            }
            if bindings.values().any(|(new_id, _)| {
                !bindings.contains_key(new_id) && scan.schema.index_of_id(*new_id).is_some()
            }) {
                return false;
            }
            for field in &mut scan.schema.fields {
                if let Some((new_id, new_qual)) = bindings.get(&field.column_id()) {
                    field.id = *new_id;
                    field.qualifier = new_qual.clone();
                }
            }
            for predicate in &mut scan.filters {
                rebind_inlined_expr(predicate, bindings);
            }
            true
        }
        _ => false,
    }
}

/// Directly stamp the consumer `CteRef` schema's SSA `ColumnId`s and relation qualifiers onto a
/// scan-backed CTE definition so inlined CTE scans match direct table scans without an extra
/// identity `Project` wrapper.
fn try_rebind_inlined_scan(plan: &mut LogicalPlan, source: &Schema, target: &Schema) -> bool {
    if source.len() != target.len() {
        return false;
    }
    let mut bindings = HashMap::with_capacity(source.len());
    for (src, dst) in source.fields.iter().zip(&target.fields) {
        if src.name != dst.name
            || src.data_type != dst.data_type
            || src.nullable != dst.nullable
            || !src.column_id().is_bound()
            || !dst.column_id().is_bound()
        {
            return false;
        }
        if bindings
            .insert(src.column_id(), (dst.column_id(), dst.qualifier.clone()))
            .is_some()
        {
            return false;
        }
    }
    rebind_inlined_scan_inner(plan, source, &bindings)
}

fn replace_cte_refs(
    plan: LogicalPlan,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(plan));
    }
    transform_plan_up(plan, &mut |node| {
        if let LogicalPlan::CteRef { id, schema } = &node {
            if let Some((definition, remaining)) = inlined.get_mut(id) {
                let source = definition.schema_ref().into_owned();
                if source.len() != schema.len()
                    || source
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .any(|(a, b)| a.data_type != b.data_type)
                {
                    return Ok(Transformed::no(node));
                }
                let exact_match = source == *schema
                    && source
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .all(|(a, b)| a.qualifier == b.qualifier);
                *remaining -= 1;
                let mut replacement = if *remaining == 0 {
                    inlined.remove(id).unwrap().0
                } else {
                    definition.clone()
                };
                if exact_match || try_rebind_inlined_scan(&mut replacement, &source, schema) {
                    return Ok(Transformed::yes(replacement));
                }
                // Preserve the consumer site's SSA ColumnIds and display qualifiers via a
                // 1-to-1 remapping projection (subsequently folded by RedundantElimination).
                let exprs = source
                    .fields
                    .iter()
                    .zip(&schema.fields)
                    .map(|(src, _dst)| goose_ir::col_ref(src))
                    .collect();
                return Ok(Transformed::yes(LogicalPlan::Project {
                    input: Box::new(replacement),
                    exprs,
                    schema: schema.clone(),
                }));
            }
            return Ok(Transformed::no(node));
        }
        goose_ir::transform_plan_exprs(node, &mut |e| replace_cte_refs_in_expr(e, inlined))
    })
}

pub struct InlineCte;
impl OptimizerRule for InlineCte {
    fn name(&self) -> &'static str {
        "InlineCte"
    }

    fn builtin_id(&self) -> Option<crate::BuiltinRuleId> {
        Some(crate::BuiltinRuleId::InlineCte)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false, Some(root_id)));
        }

        let analysis = crate::algebra::CteBlockAnalysis::analyze_with_memo(&plan, root_id, memo);
        let mut uses = HashMap::new();
        let mut filtered: HashMap<u64, Vec<ConsumerRead>> = HashMap::new();
        plan.visit_reachable(&mut uses, &mut |node| {
            if let LogicalPlan::Filter { input, predicate } = node
                && let LogicalPlan::CteRef { id, schema } = input.as_ref()
            {
                let read = ConsumerRead::filtered(predicate, schema);
                filtered.entry(*id).or_default().push(read);
            }
        });

        #[cfg(debug_assertions)]
        let mut removed = std::collections::HashSet::new();
        let res = transform_plan_up(plan, &mut |mut node| match &mut node {
            LogicalPlan::WithCtes { ctes, body } => {
                let with_ptr = ctes.as_ptr() as usize;
                #[cfg(debug_assertions)]
                removed.extend(ctes.iter().map(|cte| cte.id));
                let mut changed = false;
                let mut kept: Vec<(usize, CteDef)> = Vec::with_capacity(ctes.len());
                let mut to_inline = HashMap::new();
                let mut orig_pos: HashMap<u64, usize> = HashMap::with_capacity(ctes.len());

                for (idx, cte) in std::mem::take(ctes).into_iter().enumerate() {
                    let count = uses.get(&cte.id).copied().unwrap_or(0);
                    if count == 0 {
                        changed = true;
                        continue;
                    }
                    orig_pos.insert(cte.id, idx);
                    // Inline any earlier eligible CTEs referenced inside this definition first.
                    let mut cte_plan = cte.plan;
                    if !to_inline.is_empty() {
                        let r = replace_cte_refs(cte_plan, &mut to_inline)?;
                        changed |= r.transformed;
                        cte_plan = r.data;
                    }
                    let allow_registry = !analysis.is_blocked(with_ptr, cte.id);
                    let mut repeats_cheaply = || {
                        let mut reads = filtered.remove(&cte.id).unwrap_or_default();
                        reads.resize(count, ConsumerRead::EVERY_ROW);
                        stats.is_none_or(|s| {
                            let rows = memo
                                .row_estimate_with_ctes(
                                    &cte_plan,
                                    goose_ir::memo::ScopeId::EMPTY,
                                    Some(s),
                                    &HashMap::new(),
                                )
                                .cardinality();
                            sharing::repeats_cheaply_with_rows(&cte_plan, rows, &reads, s)
                        })
                    };
                    if !cte.materialized
                        && (count == 1
                            || is_inlineable_scan(&cte_plan, allow_registry) && repeats_cheaply())
                    {
                        to_inline.insert(cte.id, (cte_plan, count));
                    } else {
                        kept.push((
                            idx,
                            CteDef {
                                materialized: cte.materialized,
                                id: cte.id,
                                plan: cte_plan,
                            },
                        ));
                    }
                }

                let mut body = body.take();
                if !to_inline.is_empty() {
                    let r = replace_cte_refs(body, &mut to_inline)?;
                    changed |= r.transformed;
                    body = r.data;
                }
                // Any remaining CTEs in `to_inline` were not consumed; reinsert in their original
                // topological position so dependencies are never reordered.
                if !to_inline.is_empty() {
                    for (id, (plan, _)) in to_inline {
                        let pos = orig_pos.get(&id).copied().unwrap_or(usize::MAX);
                        kept.push((
                            pos,
                            CteDef {
                                materialized: false,
                                id,
                                plan,
                            },
                        ));
                    }
                    kept.sort_by_key(|(pos, _)| *pos);
                }

                let kept: Vec<CteDef> = kept.into_iter().map(|(_, c)| c).collect();
                #[cfg(debug_assertions)]
                for cte in &kept {
                    removed.remove(&cte.id);
                }
                if kept.is_empty() {
                    Ok(Transformed::yes(body))
                } else {
                    Ok(Transformed {
                        data: LogicalPlan::WithCtes {
                            ctes: kept,
                            body: Box::new(body),
                        },
                        transformed: changed,
                    })
                }
            }
            _ => Ok(Transformed::no(node)),
        })?;
        #[cfg(debug_assertions)]
        if !removed.is_empty() {
            let mut refs = std::collections::HashSet::new();
            collect_refs(&res.data, &mut refs);
            debug_assert!(
                removed.is_disjoint(&refs),
                "dangling CTE references: {:?}",
                removed.intersection(&refs)
            );
        }
        let out_id = (!res.transformed).then_some(root_id);
        Ok((res.data, res.transformed, out_id))
    }
}

// Bound the expression copied across each level of a shared producer graph.
