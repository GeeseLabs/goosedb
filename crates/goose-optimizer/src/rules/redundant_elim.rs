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
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::transform_expr_up_opt;

use super::bindings::slot;
use super::bindings::total;
use crate::OptimizerRule;
use crate::SUBTREE_REDUNDANT_ELIM;

/// Eliminate identity projections, merge safe adjacent projections, and flatten redundant unions.
pub struct RedundantElimination;

fn is_trivial_copy(e: &Expr) -> bool {
    matches!(e, Expr::Column { .. } | Expr::Literal(_))
}

/// Safely fuse `Project(outer_exprs, Project(inner_exprs, base))` into `Project(merged, base)`.
/// Never duplicates non-trivial or fallible inner expressions, and never drops unused fallible
/// inner expressions or rewrites across nested subqueries.
fn try_merge_projects(
    outer_exprs: &[Expr],
    inner_exprs: &[Expr],
    inner_schema: &Schema,
    base_schema: &Schema,
) -> Option<Vec<Expr>> {
    if inner_exprs.len() != inner_schema.len() {
        return None;
    }
    // Count references from outer expressions into inner_schema; bail if any subquery or
    // unresolved column is present.
    let mut ref_counts = vec![0usize; inner_schema.len()];
    for oe in outer_exprs {
        let mut ok = true;
        oe.any_expr(&mut |e| {
            match e {
                Expr::ScalarSubquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::OuterColumn { .. } => {
                    ok = false;
                    return true;
                }
                Expr::Column { .. } => {
                    if let Some(idx) = slot(e, inner_schema) {
                        ref_counts[idx] += 1;
                    } else {
                        ok = false;
                        return true;
                    }
                }
                _ => {}
            }
            false
        });
        if !ok {
            return None;
        }
    }

    for (i, inner_e) in inner_exprs.iter().enumerate() {
        let body = inner_e;
        let count = ref_counts[i];
        if is_trivial_copy(body) {
            continue;
        }
        // Preserve error semantics: never drop or relocate/duplicate a potentially fallible
        // expression, and never duplicate non-trivial computations.
        if !total(body, base_schema) || count > 1 {
            return None;
        }
    }

    let mut merged = Vec::with_capacity(outer_exprs.len());
    for oe in outer_exprs {
        let rewritten = transform_expr_up_opt(oe.clone(), &mut |e| {
            if matches!(e, Expr::Column { .. }) {
                let idx = slot(&e, inner_schema)?;
                Some(Transformed::yes(inner_exprs[idx].clone()))
            } else {
                Some(Transformed::no(e))
            }
        })?
        .data;
        // Refuse merges that change an expression's inferred return type (e.g. inlining a
        // literal scale argument into ROUND(decimal, n)).
        if oe.data_type(inner_schema).ok() != rewritten.data_type(base_schema).ok() {
            return None;
        }
        merged.push(rewritten);
    }
    Some(merged)
}

fn rebind_columns(expr: &mut Expr, bindings: &HashMap<ColumnId, ColumnId>) {
    *expr = goose_ir::transform_expr_up_infallible(expr.take(), &mut |mut e| {
        if let Expr::Column { id, .. } = &mut e
            && let Some(&new) = bindings.get(id)
        {
            *id = new;
            return Transformed::yes(e);
        }
        Transformed::no(e)
    })
    .data;
}

/// Self-joins can assign fresh IDs to a scan's outputs. Move those bindings
/// down to their producer, keeping both pushed and residual predicates in sync.
#[stacksafe::stacksafe]
fn rebase_scan(
    plan: &mut LogicalPlan,
    source: &Schema,
    bindings: &HashMap<ColumnId, ColumnId>,
) -> bool {
    let rebind = |schema: &mut Schema| {
        for field in &mut schema.fields {
            if let Some(id) = bindings.get(&field.column_id()) {
                field.id = *id;
            }
        }
    };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            if predicate.contains_subquery() || !rebase_scan(input, source, bindings) {
                return false;
            }
            rebind_columns(predicate, bindings);
        }
        LogicalPlan::TableScan(scan) => {
            if scan.projected_schema() != *source
                || scan.filters.iter().any(Expr::contains_subquery)
                || scan.schema.fields.iter().any(|f| !f.column_id().is_bound())
                || bindings
                    .values()
                    .any(|&id| scan.schema.index_of_id(id).is_some())
            {
                return false;
            }
            rebind(&mut scan.schema);
            for predicate in &mut scan.filters {
                rebind_columns(predicate, bindings);
            }
        }
        // A projection below an alias owns its output IDs independently of its inputs.
        LogicalPlan::Project { schema, .. }
            if schema == source
                && bindings
                    .values()
                    .all(|&id| schema.index_of_id(id).is_none()) =>
        {
            rebind(schema)
        }
        _ => return false,
    }
    true
}

/// Exposing `src.qualifier` on an unqualified output field only affects lookups for
/// `(src.qualifier, dst.name)`. That is safe iff no other output field matches that key.
fn qualifier_compatible(
    src: &goose_ir::Field,
    dst: &goose_ir::Field,
    output: &Schema,
    idx: usize,
) -> bool {
    if dst.qualifier == src.qualifier {
        return true;
    }
    let (None, Some(q)) = (&dst.qualifier, &src.qualifier) else {
        return false;
    };
    !output.fields.iter().enumerate().any(|(j, other)| {
        j != idx
            && ((other.qualifier.as_deref() == Some(q.as_str()) && other.name == dst.name)
                || other
                    .name
                    .strip_prefix(q.as_str())
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(dst.name.as_str()))
    })
}

/// Keep a narrowing project until physical pruning knows which predicates
/// the scan can evaluate without returning their columns.
fn rebase_project(
    input: &mut LogicalPlan,
    source: &Schema,
    exprs: &mut [Expr],
    output: &Schema,
) -> bool {
    if exprs.len() != output.len()
        || exprs.len() > source.len()
        || source.fields.iter().any(|f| !f.column_id().is_bound())
    {
        return false;
    }
    let mut bindings = HashMap::new();
    let mut next = 0;
    for (out_idx, (expr, field)) in exprs.iter().zip(&output.fields).enumerate() {
        let Some(i) = direct_slot(expr, source) else {
            return false;
        };
        let src = source.field(i);
        if i < next
            || src.name != field.name
            || src.data_type != field.data_type
            || src.nullable != field.nullable
            || !qualifier_compatible(src, field, output, out_idx)
        {
            return false;
        }
        next = i + 1;
        if src.id != field.id {
            if !src.column_id().is_bound()
                || !field.column_id().is_bound()
                || slot(&col_ref(field), output).is_none()
                || slot(&col_ref(src), source) != Some(i)
            {
                return false;
            }
            bindings.insert(src.column_id(), field.column_id());
        }
    }
    if bindings.is_empty() || !rebase_scan(input, source, &bindings) {
        return false;
    }
    for expr in exprs {
        rebind_columns(expr, &bindings);
    }
    true
}

fn schemas_type_compatible(a: &goose_ir::Schema, b: &goose_ir::Schema) -> bool {
    a.len() == b.len()
        && a.fields
            .iter()
            .zip(&b.fields)
            .all(|(fa, fb)| fa.data_type == fb.data_type && (!fa.nullable || fb.nullable))
}

// Pre-check whether `unique_group_projection` can possibly eliminate this aggregate
// before forcing a full subtree `LogicalProperties` derivation.
fn unique_group_projection_candidates(
    schema: &Schema,
    groups: &[Expr],
    aggregates: &[Expr],
) -> Option<(Vec<usize>, Vec<Expr>)> {
    let slots: Vec<_> = groups
        .iter()
        .map(|e| slot(e, schema))
        .collect::<Option<_>>()?;
    if slots.is_empty()
        || slots
            .iter()
            .any(|&i| !is_substitutable_eq_type(&schema.field(i).data_type))
    {
        return None;
    }
    let mut exprs = Vec::with_capacity(groups.len() + aggregates.len());
    exprs.extend_from_slice(groups);
    for agg in aggregates {
        exprs.push(goose_ir::properties::singleton_aggregate_expr(agg, schema)?);
    }
    Some((slots, exprs))
}

fn sort_may_be_covered_or_redundant(
    input: &LogicalPlan,
    input_features: goose_ir::memo::PlanFeatures,
    input_schema: &Schema,
    exprs: &[goose_ir::SortExpr],
) -> bool {
    // Check if `strip_covered_sort` could find an earlier `Sort` through `Project*`.
    let mut cur = input;
    while let LogicalPlan::Project { input: inner, .. } = cur {
        cur = inner;
    }
    if matches!(cur, LogicalPlan::Sort { .. }) {
        return true;
    }
    // `ordered_on` requires non-empty `exprs` where every sort key resolves as a bare column.
    if exprs.is_empty()
        || exprs
            .iter()
            .any(|e| goose_ir::properties::OrderKey::resolve(e, input_schema).is_none())
    {
        return false;
    }
    // If there is a `Sort`, `CTE`, or subquery anywhere below, `cp.ordering` may be non-empty.
    if input_features.intersects(
        goose_ir::memo::PlanFeatures::HAS_SORT
            .union(goose_ir::memo::PlanFeatures::HAS_CTE)
            .union(goose_ir::memo::PlanFeatures::HAS_SUBQUERY_OR_OUTER),
    ) {
        return true;
    }
    // Without a child `Sort` or CTE, `cp.ordering` is empty, so `ordered_on` holds iff EVERY
    // sort key is proven constant in `cp.constants`. An `Aggregate` clears `ordering` and never
    // proves constants on `Sum`/`Avg`/stddev/etc. aggregate outputs.
    if let LogicalPlan::Aggregate {
        group_exprs,
        aggr_exprs,
        grouping_sets,
        default_groups,
        ..
    } = cur
        && default_groups.is_empty()
        && grouping_sets.is_empty()
        && !group_exprs.is_empty()
    {
        let key_count = group_exprs.len();
        let has_non_const_agg = |slot_idx: usize| -> bool {
            let Some(agg_idx) = slot_idx.checked_sub(key_count) else {
                return false;
            };
            let Some(agg) = aggr_exprs.get(agg_idx) else {
                return false;
            };
            !matches!(
                agg,
                Expr::Aggregate {
                    func: goose_ir::AggFunc::Count
                        | goose_ir::AggFunc::Min
                        | goose_ir::AggFunc::Max,
                    ..
                }
            )
        };
        if std::ptr::eq(cur, input) {
            if exprs
                .iter()
                .any(|k| slot(&k.expr, input_schema).is_some_and(has_non_const_agg))
            {
                return false;
            }
        } else if let LogicalPlan::Project {
            input: proj_in,
            exprs: proj_exprs,
            ..
        } = input
            && std::ptr::eq(cur, proj_in.as_ref())
        {
            let agg_schema = cur.schema_ref();
            if exprs.iter().any(|k| {
                slot(&k.expr, input_schema).is_some_and(|i| {
                    proj_exprs.get(i).is_some_and(|pe| {
                        let inner = pe;
                        match inner {
                            Expr::Column { .. } => {
                                slot(inner, &agg_schema).is_some_and(has_non_const_agg)
                            }
                            Expr::Literal(_) => false,
                            _ => inner.any_expr(&mut |e| {
                                matches!(e, Expr::Column { .. })
                                    && slot(e, &agg_schema).is_some_and(has_non_const_agg)
                            }),
                        }
                    })
                })
            }) {
                return false;
            }
        }
    }
    true
}

// An aggregate with every input column in order implements row distinctness.
fn identity_group(input: &LogicalPlan, groups: &[Expr], schema: &goose_ir::Schema) -> bool {
    let src = input.schema();
    !groups.is_empty() && schemas_type_compatible(&src, schema) && groups.len() == src.len() && groups.iter().enumerate().all(|(i,e)| {
        matches!(e, Expr::Column { id, name, qualifier, .. } if src.resolve_column(*id, qualifier.as_deref(), name) == Some(i))
    })
}

pub(crate) fn is_empty(plan: &LogicalPlan) -> bool {
    plan.is_empty_values()
}

pub(crate) fn empty(schema: Schema) -> LogicalPlan {
    LogicalPlan::empty(schema)
}

// UNION binds columns by position. Keep its output identity even when the
// surviving branch was originally a different input.
fn align(input: &mut LogicalPlan, schema: &Schema) -> Option<LogicalPlan> {
    let source = input.schema();
    if source.len() == schema.len()
        && source
            .fields
            .iter()
            .zip(&schema.fields)
            .all(|(branch, output)| branch == output && branch.qualifier == output.qualifier)
    {
        return Some(input.take());
    }
    if !schemas_type_compatible(&source, schema) {
        return None;
    }
    let exprs = source
        .fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let expr = col_ref(field);
            (slot(&expr, &source) == Some(i)).then_some(expr)
        })
        .collect::<Option<_>>()?;
    Some(LogicalPlan::Project {
        input: Box::new(input.take()),
        exprs,
        schema: schema.clone(),
    })
}

fn reduce_empty_join(
    plan: &mut LogicalPlan,
    children: &[Arc<LogicalProperties>],
) -> Option<LogicalPlan> {
    use JoinType::*;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        schema,
    } = plan
    else {
        return None;
    };
    let (l, r) = (is_empty(left), is_empty(right));
    if !(l || r) {
        return None;
    }
    // Keys may still be evaluated on the nonempty input, even with no matches.
    let (ls, rs) = (left.schema_ref(), right.schema_ref());
    let (on, _) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs);
    if on
        .iter()
        .any(|(a, b)| (!l && !total(a, &ls)) || (!r && !total(b, &rs)))
    {
        return None;
    }
    if *join_type == LeftAnti && r {
        return align(left, schema);
    }
    let empty_result = match join_type {
        Inner | Cross | LeftSemi | RightSemi => true,
        Left | LeftAnti => l,
        Right => r,
        _ => false,
    };
    (empty_result && (l || children[0].infallible) && (r || children[1].infallible))
        .then(|| empty(schema.clone()))
}

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_UNION_INPUT_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

fn flatten_union(
    children: &[Arc<LogicalProperties>],
    inputs: Vec<LogicalPlan>,
    outer_distinct: bool,
    schema: goose_ir::Schema,
) -> Transformed<LogicalPlan> {
    // Even an empty input can block pushdown through a union. Keep that
    // boundary if removing or flattening it could hide a sibling's error.
    // Under DISTINCT or grouping the child already summarizes the union.
    let can_prune = children.iter().all(|props| {
        #[cfg(feature = "test-utils")]
        TEST_UNION_INPUT_CHECKS.with(|c| c.set(c.get() + 1));
        props.infallible
    });
    let mut pending: Vec<_> = inputs.into_iter().rev().collect();
    let mut out = Vec::new();
    let mut changed = false;
    while let Some(mut node) = pending.pop() {
        match &mut node {
            LogicalPlan::Union {
                inputs,
                schema: child_schema,
            } if schemas_type_compatible(child_schema, &schema)
                && (can_prune
                    || super::predicate_pushdown::schema_has_unique_legacy_keys(child_schema)) =>
            {
                changed = true;
                pending.extend(std::mem::take(inputs).into_iter().rev());
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema: child_schema,
            } if outer_distinct
                && aggr_exprs.is_empty()
                && grouping_sets.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, child_schema) =>
            {
                changed = true;
                pending.push(input.take());
            }
            LogicalPlan::Values { rows, .. } if rows.is_empty() && can_prune => changed = true,
            _ => out.push(node),
        }
    }
    if out.is_empty() {
        return Transformed::yes(empty(schema));
    }
    if can_prune
        && let [only] = out.as_mut_slice()
        && let Some(single) = align(only, &schema)
    {
        return Transformed::yes(single);
    }
    let plan = LogicalPlan::Union {
        inputs: out,
        schema,
    };
    if changed {
        Transformed::yes(plan)
    } else {
        Transformed::no(plan)
    }
}

// A later sort supersedes an earlier sort through cardinality-preserving
// column copies. Stop at LIMIT, windows and other order-sensitive consumers.
fn strip_covered_sort(
    input: &mut LogicalPlan,
    input_props: &LogicalProperties,
    keys: &[goose_ir::SortExpr],
) -> bool {
    let mut candidate = &*input;
    loop {
        candidate = match candidate {
            LogicalPlan::Sort { .. } => break,
            LogicalPlan::Project { input, .. } => input,
            _ => return false,
        };
    }
    if !input_props.ordered_on(keys, &input.schema_ref()) {
        return false;
    }
    #[stacksafe::stacksafe]
    fn strip(child: &mut LogicalPlan, count: usize) -> bool {
        match child {
            LogicalPlan::Project { input, exprs, .. } if exprs.iter().all(is_trivial_copy) => {
                strip(input, count)
            }
            LogicalPlan::Sort { input, exprs }
                if exprs.len() == count && exprs.iter().all(|k| k.expr.is_infallible()) =>
            {
                *child = input.take();
                true
            }
            _ => false,
        }
    }
    strip(input, keys.len())
}

impl OptimizerRule for RedundantElimination {
    fn name(&self) -> &'static str {
        "RedundantElimination"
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
            Some((SUBTREE_REDUNDANT_ELIM, false)),
            goose_ir::memo::PlanFeatures::EMPTY,
            &mut |mut node, node_id, child_ids, memo, scope, env| match &mut node {
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::Window { input, .. }
                | LogicalPlan::Unnest { input, .. }
                    if is_empty(input) =>
                {
                    let e = empty((*memo.schema_of(node_id)).clone());
                    let eid = memo.intern_with_children(&e, &[]);
                    Ok((Transformed::yes(e), Some(eid)))
                }
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    default_groups,
                    ..
                } if is_empty(input) && !group_exprs.is_empty() && default_groups.is_empty() => {
                    let e = empty((*memo.schema_of(node_id)).clone());
                    let eid = memo.intern_with_children(&e, &[]);
                    Ok((Transformed::yes(e), Some(eid)))
                }
                LogicalPlan::Project { input, exprs, .. }
                    if is_empty(input)
                        && exprs
                            .iter()
                            .all(|e| total(e, &memo.schema_of(child_ids[0]))) =>
                {
                    let e = empty((*memo.schema_of(node_id)).clone());
                    let eid = memo.intern_with_children(&e, &[]);
                    Ok((Transformed::yes(e), Some(eid)))
                }
                LogicalPlan::Join { left, right, .. } => {
                    if !(is_empty(left) || is_empty(right)) {
                        return Ok((Transformed::no(node), Some(node_id)));
                    }
                    let lp = memo.properties_with_env(left, child_ids[0], scope, env);
                    let rp = memo.properties_with_env(right, child_ids[1], scope, env);
                    Ok(match reduce_empty_join(&mut node, &[lp, rp]) {
                        Some(replacement) => (Transformed::yes(replacement), None),
                        None => (Transformed::no(node), Some(node_id)),
                    })
                }
                LogicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch,
                } => {
                    let cp = memo.properties_with_env(input, child_ids[0], scope, env);
                    if cp.infallible && fetch.is_none_or(|n| cp.max_rows.is_some_and(|m| m <= n)) {
                        Ok((Transformed::yes(input.take()), Some(child_ids[0])))
                    } else {
                        Ok((Transformed::no(node), Some(node_id)))
                    }
                }
                LogicalPlan::Sort { input, exprs } => {
                    let in_schema = memo.schema_of(child_ids[0]);
                    if !sort_may_be_covered_or_redundant(
                        input,
                        memo.features_of(child_ids[0]),
                        &in_schema,
                        exprs,
                    ) {
                        return Ok((Transformed::no(node), Some(node_id)));
                    }
                    let cp = memo.properties_with_env(input, child_ids[0], scope, env);
                    if cp.ordered_on(exprs, &in_schema) {
                        return Ok((Transformed::yes(input.take()), Some(child_ids[0])));
                    }
                    let changed = strip_covered_sort(input, &cp, exprs);
                    let oid = if changed { None } else { Some(node_id) };
                    Ok((
                        Transformed {
                            data: node,
                            transformed: changed,
                        },
                        oid,
                    ))
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let mut changed = false;
                    let mut cur_child_id = Some(child_ids[0]);
                    let mut visible = memo.schema_of(child_ids[0]);
                    if let LogicalPlan::Project {
                        input: inner_input,
                        exprs: inner_exprs,
                        schema: inner_schema,
                    } = input.as_mut()
                        && schemas_type_compatible(inner_schema, &visible)
                    {
                        let inner_id = memo.child_ids_of(child_ids[0])[0];
                        let base_schema = memo.schema_of(inner_id);
                        if let Some(merged) =
                            try_merge_projects(exprs, inner_exprs, &visible, &base_schema)
                        {
                            let new_in = inner_input.take();
                            **input = new_in;
                            *exprs = merged;
                            visible = base_schema;
                            cur_child_id = Some(inner_id);
                            changed = true;
                        }
                    }
                    let mut owned_input_schema: Option<Schema> = None;
                    if *schema != *visible && rebase_project(input, &visible, exprs, schema) {
                        owned_input_schema = Some(input.schema());
                        cur_child_id = None;
                        changed = true;
                    }
                    let final_schema = owned_input_schema.as_ref().unwrap_or(visible.as_ref());
                    if exprs.len() == final_schema.len()
                        && *schema == *final_schema
                        && exprs.iter().enumerate().all(|(i, e)| {
                            qualifier_compatible(final_schema.field(i), schema.field(i), schema, i)
                                && direct_slot(e, final_schema) == Some(i)
                        })
                    {
                        return Ok((Transformed::yes(input.take()), cur_child_id));
                    }
                    let oid = if !changed {
                        Some(node_id)
                    } else {
                        cur_child_id.map(|cid| memo.intern_with_children(&node, &[cid]))
                    };
                    Ok((
                        Transformed {
                            data: node,
                            transformed: changed,
                        },
                        oid,
                    ))
                }
                LogicalPlan::Union { inputs, schema } => {
                    let may_flatten = inputs.len() <= 1
                        || inputs
                            .iter()
                            .any(|p| matches!(p, LogicalPlan::Union { .. }) || p.is_empty_values());
                    if !may_flatten {
                        return Ok((Transformed::no(node), Some(node_id)));
                    }
                    let child_props: Vec<Arc<LogicalProperties>> = inputs
                        .iter()
                        .zip(child_ids)
                        .map(|(p, &cid)| memo.properties_with_env(p, cid, scope, env))
                        .collect();
                    let res = flatten_union(
                        &child_props,
                        std::mem::take(inputs),
                        false,
                        std::mem::replace(schema, goose_ir::Schema::empty()),
                    );
                    let oid = (!res.transformed).then_some(node_id);
                    Ok((res, oid))
                }
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    schema,
                } if aggr_exprs.is_empty()
                    && grouping_sets.is_empty()
                    && default_groups.is_empty()
                    && identity_group(input, group_exprs, schema)
                    && matches!(input.as_ref(), LogicalPlan::Union { .. }) =>
                {
                    let union_props = memo.properties_with_env(input, child_ids[0], scope, env);
                    let LogicalPlan::Union {
                        inputs,
                        schema: union_schema,
                    } = input.as_mut()
                    else {
                        unreachable!()
                    };
                    let result = flatten_union(
                        &[union_props],
                        std::mem::take(inputs),
                        true,
                        std::mem::replace(union_schema, goose_ir::Schema::empty()),
                    );
                    let changed = result.transformed;
                    **input = result.data;
                    let oid = (!changed).then_some(node_id);
                    Ok((
                        Transformed {
                            data: node,
                            transformed: changed,
                        },
                        oid,
                    ))
                }
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    schema,
                } if default_groups.is_empty() && grouping_sets.is_empty() => {
                    if group_exprs.is_empty() {
                        return Ok((Transformed::no(node), Some(node_id)));
                    }
                    let in_schema = memo.schema_of(child_ids[0]);
                    let Some((slots, exprs)) =
                        unique_group_projection_candidates(&in_schema, group_exprs, aggr_exprs)
                    else {
                        return Ok((Transformed::no(node), Some(node_id)));
                    };
                    let cp = memo.properties_with_env(input, child_ids[0], scope, env);
                    if cp.unique_on(&slots) {
                        let proj = LogicalPlan::Project {
                            input: Box::new(input.take()),
                            exprs,
                            schema: schema.clone(),
                        };
                        let pid = memo.intern_with_children(&proj, &[child_ids[0]]);
                        return Ok((Transformed::yes(proj), Some(pid)));
                    }
                    Ok((Transformed::no(node), Some(node_id)))
                }
                _ => Ok((Transformed::no(node), Some(node_id))),
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}
