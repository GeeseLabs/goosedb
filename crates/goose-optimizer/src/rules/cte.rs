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
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueDomain;
use goose_ir::domain::ValueRange;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::widen_domain;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use super::bindings::ExprKey;
use super::bindings::column_id;
use super::bindings::count_slot_fields;
use super::bindings::map_columns;
use super::bindings::resolved_col_ref;
use super::bindings::single_slot;
use super::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use super::predicate_pushdown::predicate_bytes;
use crate::OptimizerRule;

/// CTE rewrites can only change definitions attached to the relational tree.
/// Given a definition, its consumers can also occur in expression subqueries.
#[stacksafe::stacksafe]
pub(crate) fn contains_cte(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. }
    ) || plan.children().into_iter().any(contains_cte)
}

/// Visit only the expressions directly attached to `plan` (without recursing into relational
/// child plans), invoking `f` for each nested subquery plan found inside those expressions.
pub(crate) fn visit_direct_subqueries(plan: &LogicalPlan, f: &mut impl FnMut(&LogicalPlan)) {
    plan.any_direct_expr(&mut |expr| {
        match expr {
            Expr::ScalarSubquery(sub)
            | Expr::Exists { subquery: sub, .. }
            | Expr::InSubquery { subquery: sub, .. } => f(sub),
            _ => {}
        }
        false
    });
}

pub(super) fn wrap_or_merge_ctes(mut plan: LogicalPlan, new_defs: Vec<CteDef>) -> LogicalPlan {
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

/// Collect table sources whose statistics the executable query can use.
pub fn statistics_tables(plan: &LogicalPlan) -> std::collections::BTreeSet<String> {
    let mut tables = std::collections::BTreeSet::new();
    visit_reachable(plan, &mut HashMap::new(), &mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            tables.insert(scan.table_name.clone());
        }
    });
    tables
}

/// Definitions are in dependency order. Walk backwards from the body so an
/// unused CTE cannot trigger metadata I/O or count as a use of another CTE.
#[stacksafe::stacksafe]
pub(crate) fn visit_reachable(
    plan: &LogicalPlan,
    uses: &mut HashMap<u64, usize>,
    visit: &mut impl FnMut(&LogicalPlan),
) {
    visit(plan);
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            *uses.entry(*id).or_default() += 1;
        }
        LogicalPlan::WithCtes { ctes, body } => {
            visit_reachable(body, uses, visit);
            for cte in ctes.iter().rev() {
                if uses.get(&cte.id).copied().unwrap_or(0) > 0 {
                    visit_reachable(&cte.plan, uses, visit);
                }
            }
        }
        _ => {
            visit_direct_subqueries(plan, &mut |sub| visit_reachable(sub, uses, visit));
            for child in plan.children() {
                visit_reachable(child, uses, visit);
            }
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
            visit_direct_subqueries(plan, &mut |sub| collect_refs(sub, out));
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

/// Repeated consumers of a scan can each push their own predicates and projections,
/// unless the scan carries a computed scalar-function filter that `CommonSubplans`
/// intentionally buffers as a shared CTE.
fn has_computed_filter_expr(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| matches!(node, Expr::ScalarFunction { .. }))
}

fn is_inlineable_scan(mut plan: &LogicalPlan, allow_registry: bool) -> bool {
    let safe_expr = |e: &Expr, schema: &goose_ir::Schema| {
        if allow_registry {
            expr_is_infallible(e, Some(schema))
        } else {
            e.is_infallible()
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
    transform_expr_up(expr, &mut |mut node| match &mut node {
        Expr::ScalarSubquery(sub)
        | Expr::Exists { subquery: sub, .. }
        | Expr::InSubquery { subquery: sub, .. } => {
            let r = replace_cte_refs(sub.take(), inlined)?;
            **sub = r.data;
            Ok(Transformed {
                data: node,
                transformed: r.transformed,
            })
        }
        _ => Ok(Transformed::no(node)),
    })
}

fn rebind_inlined_expr(
    expr: &mut Expr,
    bindings: &HashMap<goose_ir::ColumnId, (goose_ir::ColumnId, Option<String>)>,
) {
    *expr = goose_ir::transform_expr_up_infallible(expr.take(), &mut |mut e| {
        if let Expr::Column { id, qualifier, .. } = &mut e
            && let Some((new_id, new_qualifier)) = bindings.get(id)
        {
            *id = *new_id;
            if qualifier.is_some() {
                *qualifier = new_qualifier.clone();
            }
            return Transformed::yes(e);
        }
        Transformed::no(e)
    })
    .data;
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
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false));
        }

        let analysis = crate::algebra::CteBlockAnalysis::analyze(&plan);
        let mut uses = HashMap::new();
        visit_reachable(&plan, &mut uses, &mut |_| {});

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
                    if !cte.materialized
                        && (count == 1 || is_inlineable_scan(&cte_plan, allow_registry))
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
        Ok((res.data, res.transformed))
    }
}

// Bound the expression copied across each level of a shared producer graph.
const MAX_CTE_DISJUNCTS: usize = 8;
pub(crate) const MAX_CTE_PREDICATE_NODES: usize = 128;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_CTE_DEDUP_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_REBOUND_COLUMNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_COLLECT_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_CTE_SITE_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_REPLAY_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

pub(crate) fn expr_node_count(e: &Expr) -> usize {
    let mut count = 0;
    e.any_expr(&mut |_| {
        count += 1;
        count > MAX_CTE_PREDICATE_NODES
    });
    count
}

/// Equal layouts replay directly. All other consumers share the same first-match
/// producer index when checking that a retained key stays at its position.
pub(super) struct Replay<'a> {
    producer: &'a Schema,
    index: OnceCell<SchemaSlotIndex<'a>>,
}

impl<'a> Replay<'a> {
    pub(super) fn new(producer: &'a Schema) -> Self {
        Self {
            producer,
            index: OnceCell::new(),
        }
    }

    fn index(&self) -> &SchemaSlotIndex<'a> {
        self.index.get_or_init(|| {
            count_slot_fields(self.producer.len());
            #[cfg(feature = "test-utils")]
            TEST_REPLAY_FIELDS.set(TEST_REPLAY_FIELDS.get() + self.producer.len());
            SchemaSlotIndex::new(self.producer)
        })
    }

    pub(super) fn matches<'b>(&'b self, consumer: &'b Schema) -> impl Fn(usize) -> bool + 'b {
        let producer = self.producer;
        let index = (producer != consumer).then(|| self.index());
        move |i| {
            i < producer.len()
                && index.is_none_or(|index| {
                    #[cfg(feature = "test-utils")]
                    TEST_REPLAY_FIELDS.set(TEST_REPLAY_FIELDS.get() + 1);
                    if producer.len() != consumer.len() {
                        return false;
                    }
                    let p = producer.field(i);
                    let c = consumer.field(i);
                    if p.data_type != c.data_type {
                        return false;
                    }
                    let id = c.column_id();
                    id.is_bound()
                        && (index.first_by_id(id) == Some(i)
                            || (index.first_by_id(id).is_none()
                                && p.name == c.name
                                && p.nullable == c.nullable))
                })
        }
    }
}

// The totality check resolves operand types too. For a single-slot
// restriction, give it just the field that the input index resolved.
fn filter_restrictions(
    input: &LogicalPlan,
    predicate: &Expr,
    restrictions: &mut Vec<Expr>,
    split_truncated: &mut bool,
    fallible_above: &mut bool,
) -> bool {
    let schema = input.schema_ref();
    let parts = goose_ir::split_conjunction(predicate.clone());
    let index = (parts.len() > 1).then(|| SchemaSlotIndex::new(&schema));
    let total = |e: &Expr| {
        if let Some(index) = &index
            && let Some(i) = single_slot(e, |c| index.unique_slot(c))
        {
            return expr_is_infallible(e, Some(&Schema::new(vec![schema.field(i).clone()])));
        }
        expr_is_infallible(e, Some(&schema))
    };
    let safe_prefix = parts.iter().take_while(|e| total(e)).count();
    let safe = if safe_prefix < parts.len() {
        *split_truncated |= !restrictions.is_empty() || parts[safe_prefix + 1..].iter().any(total);
        restrictions.clear();
        *fallible_above = true;
        false
    } else {
        // AND also requires boolean operands. Fall back to the full check for
        // untyped terms whose types are only available through the schema.
        parts.len() == 1
            || parts
                .iter()
                .all(|e| !matches!(e, Expr::Column { .. }) && e.get_type() == DataType::Boolean)
            || expr_is_infallible(predicate, Some(&schema))
    };
    restrictions.extend(parts.into_iter().take(safe_prefix));
    safe
}

fn project_restrictions(restrictions: &[Expr], schema: &Schema, exprs: &[Expr]) -> Vec<Expr> {
    let index = std::cell::LazyCell::new(|| SchemaSlotIndex::new(schema));
    restrictions
        .iter()
        .filter_map(|p| {
            map_columns(p, |c| {
                let e = exprs.get(index.unique_slot(c)?)?;
                matches!(e, Expr::Column { .. }).then(|| e.clone())
            })
        })
        .collect()
}

/// PredicatePushdown moves consumer restrictions through ordinary projections first.
pub struct SharedCteFilters;
impl OptimizerRule for SharedCteFilters {
    fn name(&self) -> &'static str {
        "SharedCteFilters"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        let root_id = memo.intern(&plan);
        let (plan, changed, _) = self.optimize_with_memo_id(plan, root_id, None, &mut memo)?;
        Ok((plan, changed))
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
        if !memo
            .features_of(root_id)
            .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            return Ok((plan, false, Some(root_id)));
        }

        use goose_ir::combine_conjunction;
        use goose_ir::split_conjunction;

        struct Consumer {
            schema: Arc<Schema>,
            predicate: Option<Expr>,
            truncated: bool,
        }
        type UseMap = HashMap<u64, Vec<Consumer>>;

        #[stacksafe::stacksafe]
        fn collect(
            p: &LogicalPlan,
            mut restrictions: Vec<Expr>,
            mut split_truncated: bool,
            mut fallible_above: bool,
            m: &mut UseMap,
        ) {
            #[cfg(feature = "test-utils")]
            TEST_CTE_COLLECT_NODES.with(|c| c.set(c.get() + 1));
            visit_direct_subqueries(p, &mut |sub| collect(sub, vec![], false, false, m));
            match p {
                LogicalPlan::CteRef { id, schema } => {
                    m.entry(*id).or_default().push(Consumer {
                        schema: Arc::new(schema.clone()),
                        predicate: combine_conjunction(restrictions),
                        truncated: split_truncated || fallible_above,
                    });
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, restrictions, split_truncated, fallible_above, m);
                    for cte in ctes.iter().rev() {
                        collect(&cte.plan, vec![], false, false, m);
                    }
                }
                LogicalPlan::Filter { input, predicate } => {
                    filter_restrictions(
                        input,
                        predicate,
                        &mut restrictions,
                        &mut split_truncated,
                        &mut fallible_above,
                    );
                    collect(input, restrictions, split_truncated, fallible_above, m);
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let source = input.schema_ref();
                    if !exprs.iter().all(|e| expr_is_infallible(e, Some(&source))) {
                        return collect(
                            input,
                            vec![],
                            split_truncated || !restrictions.is_empty(),
                            true,
                            m,
                        );
                    }
                    let before_len = restrictions.len();
                    let translated = project_restrictions(&restrictions, schema, exprs);
                    let dropped = translated.len() < before_len;
                    collect(
                        input,
                        translated,
                        split_truncated || dropped,
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Window {
                    input,
                    window_exprs,
                    ..
                } => {
                    let can_split = !window_exprs.is_empty()
                        && window_exprs.iter().all(|w| !w.partition_by.is_empty());
                    collect(
                        input,
                        vec![],
                        split_truncated || (can_split && !restrictions.is_empty()),
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::Aggregate { input, .. }
                | LogicalPlan::Unnest { input, .. } => {
                    collect(
                        input,
                        vec![],
                        split_truncated || !restrictions.is_empty(),
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Union { inputs, .. } => {
                    let child_split = split_truncated || !restrictions.is_empty();
                    for c in inputs {
                        collect(c, vec![], child_split, fallible_above, m);
                    }
                }
                _ => {
                    // Preserve `split_truncated` across joins while keeping `main`'s multi-use
                    // CTE pushdown across outer ratio filters/projects above joins (required by
                    // TPC-DS DS04/DS31/DS75 where `SharedCteFilters` already pushes `d_year`
                    // bounds into shared `SUM` CTEs on `main`). All new PR #578 CTE pushdowns
                    // (single-use, materialized, domain union, schema-aware range merge) remain
                    // strictly gated on `producer_infallible`.
                    for c in p.children() {
                        collect(c, vec![], split_truncated, false, m);
                    }
                }
            }
        }
        #[stacksafe::stacksafe]
        fn projected_node_count(mut plan: &LogicalPlan, pred: &Expr, bytes: &mut usize) -> usize {
            // The node limit bounds each path. Every branch and expansion
            // draws from the same byte budget, including nested unions.
            let Some(remaining) = bytes.checked_sub(predicate_bytes(pred)) else {
                return MAX_CTE_PREDICATE_NODES + 1;
            };
            *bytes = remaining;
            use super::bindings::slot;
            let add_parts = |a: usize, b: usize| {
                if a > 0 && b > 0 {
                    a.saturating_add(1).saturating_add(b)
                } else {
                    a.max(b)
                }
            };
            let mut current = pred.clone();
            let mut kept_above = 0usize;
            let mut max_nodes = expr_node_count(&current);
            if max_nodes > MAX_CTE_PREDICATE_NODES {
                return max_nodes;
            }
            loop {
                match plan {
                    LogicalPlan::WithCtes { body, .. } => plan = body,
                    LogicalPlan::Project {
                        input,
                        exprs,
                        schema,
                    } => {
                        let replacement = |c: &Expr| exprs.get(slot(c, schema)?);
                        let mut pushed = Vec::new();
                        let mut kept = 0usize;
                        for conj in split_conjunction(current.clone()) {
                            let mut budget =
                                super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
                            if let Some(mapped) = super::predicate_pushdown::substitute_columns(
                                &conj,
                                replacement,
                                &mut budget,
                                bytes,
                            ) {
                                pushed.push(mapped);
                            } else if *bytes == 0 {
                                return MAX_CTE_PREDICATE_NODES + 1;
                            } else {
                                kept = add_parts(kept, expr_node_count(&conj));
                            }
                        }
                        let Some(next) = combine_conjunction(pushed) else {
                            return max_nodes;
                        };
                        kept_above = add_parts(kept_above, kept);
                        max_nodes = max_nodes.max(add_parts(kept_above, expr_node_count(&next)));
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        current = next;
                        plan = input;
                    }
                    LogicalPlan::Union { inputs, schema } => {
                        if predicate_bytes(&current).saturating_mul(inputs.len()) > *bytes {
                            return MAX_CTE_PREDICATE_NODES + 1;
                        }
                        for branch in inputs {
                            let b_schema = branch.schema_ref();
                            let Some(mapped) = map_columns(&current, |c| {
                                resolved_col_ref(&b_schema, slot(c, schema)?)
                            }) else {
                                continue;
                            };
                            #[cfg(feature = "test-utils")]
                            super::predicate_pushdown::test_counters::TEST_UNION_COPY_BYTES
                                .with(|c| c.set(c.get() + predicate_bytes(&mapped)));
                            let branch_nodes = projected_node_count(branch, &mapped, bytes);
                            max_nodes = max_nodes.max(add_parts(kept_above, branch_nodes));
                            if max_nodes > MAX_CTE_PREDICATE_NODES {
                                return max_nodes;
                            }
                        }
                        return max_nodes;
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_exprs,
                        grouping_sets,
                        default_groups,
                        schema,
                        ..
                    } if !group_exprs.is_empty() => {
                        let conjuncts = split_conjunction(current.clone());
                        let key_count =
                            goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
                        let (defaults_cleared, live_sets): (bool, Vec<&goose_ir::GroupingSet>) = {
                            let rejects =
                                super::predicate_pushdown::rejected_constants(&conjuncts, schema);
                            let cleared = default_groups.is_empty()
                                || default_groups.iter().all(|row| {
                                    row.iter()
                                        .take(key_count)
                                        .enumerate()
                                        .any(|(i, v)| rejects(i, v))
                                });
                            let sets = if !cleared || grouping_sets.is_empty() {
                                Vec::new()
                            } else {
                                let surviving: Vec<_> = grouping_sets
                                    .iter()
                                    .filter(|set| {
                                        !rejects(
                                            group_exprs.len(),
                                            &goose_ir::ScalarValue::Int64(set.id),
                                        ) && !(0..group_exprs.len()).any(|i| {
                                            !set.keys.contains(&i)
                                                && rejects(
                                                    i,
                                                    &goose_ir::ScalarValue::Null(
                                                        schema.field(i).data_type.clone(),
                                                    ),
                                                )
                                        })
                                    })
                                    .collect();
                                if surviving.is_empty() {
                                    grouping_sets.iter().collect()
                                } else {
                                    surviving
                                }
                            };
                            (cleared, sets)
                        };
                        if !defaults_cleared {
                            return max_nodes;
                        }
                        let replacement = |c: &Expr| {
                            let i = slot(c, schema)?;
                            if !grouping_sets.is_empty()
                                && !live_sets.iter().all(|s| s.keys.contains(&i))
                            {
                                return None;
                            }
                            group_exprs.get(i)
                        };
                        let mut pushed = Vec::new();
                        let mut kept = 0usize;
                        for conj in conjuncts {
                            let mut budget =
                                super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
                            if let Some(mapped) = super::predicate_pushdown::substitute_columns(
                                &conj,
                                replacement,
                                &mut budget,
                                bytes,
                            ) {
                                pushed.push(mapped);
                            } else if *bytes == 0 {
                                return MAX_CTE_PREDICATE_NODES + 1;
                            } else {
                                kept = add_parts(kept, expr_node_count(&conj));
                            }
                        }
                        let Some(next) = combine_conjunction(pushed) else {
                            return max_nodes;
                        };
                        kept_above = add_parts(kept_above, kept);
                        max_nodes = max_nodes.max(add_parts(kept_above, expr_node_count(&next)));
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        current = next;
                        plan = input;
                    }
                    LogicalPlan::Join {
                        left, right, kind, ..
                    } => {
                        let plan_schema = plan.schema_ref();
                        let columns = super::predicate_pushdown::JoinColumns::new(
                            left,
                            right,
                            Some((&plan_schema, kind.schema_join_type())),
                        );
                        let conjuncts = split_conjunction(current.clone());
                        let mut retained = kept_above;
                        let mut left_parts = Vec::new();
                        let mut right_parts = Vec::new();
                        for c in conjuncts {
                            match columns.side(&c) {
                                super::predicate_pushdown::JoinSide::Left => left_parts.push(c),
                                super::predicate_pushdown::JoinSide::Right => right_parts.push(c),
                                super::predicate_pushdown::JoinSide::Both => {
                                    retained = add_parts(retained, expr_node_count(&c));
                                    if matches!(
                                        c,
                                        Expr::BinaryExpr {
                                            op: goose_ir::BinaryOp::Or,
                                            ..
                                        }
                                    ) {
                                        if let Some(p) = super::disjunction::side_predicate_by(
                                            &c,
                                            &plan_schema,
                                            |e| {
                                                columns.side(e)
                                                    == super::predicate_pushdown::JoinSide::Left
                                            },
                                        ) {
                                            left_parts.push(p);
                                        }
                                        if let Some(p) = super::disjunction::side_predicate_by(
                                            &c,
                                            &plan_schema,
                                            |e| {
                                                columns.side(e)
                                                    == super::predicate_pushdown::JoinSide::Right
                                            },
                                        ) {
                                            right_parts.push(p);
                                        }
                                    }
                                }
                                super::predicate_pushdown::JoinSide::Neither
                                | super::predicate_pushdown::JoinSide::Unresolved => {
                                    retained = add_parts(retained, expr_node_count(&c));
                                }
                            }
                        }
                        max_nodes = max_nodes.max(retained);
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        for (child, parts) in
                            [(left.as_ref(), left_parts), (right.as_ref(), right_parts)]
                        {
                            if let Some(sub) = combine_conjunction(parts) {
                                let child_nodes = projected_node_count(child, &sub, bytes);
                                max_nodes = max_nodes.max(add_parts(retained, child_nodes));
                                if max_nodes > MAX_CTE_PREDICATE_NODES {
                                    return max_nodes;
                                }
                            }
                        }
                        return max_nodes;
                    }
                    LogicalPlan::Filter { input, .. }
                    | LogicalPlan::Sort { input, .. }
                    | LogicalPlan::Window { input, .. }
                    | LogicalPlan::Unnest { input, .. } => plan = input,
                    _ => return max_nodes,
                }
            }
        }
        fn restriction(
            plan: &LogicalPlan,
            consumers: Vec<Consumer>,
            scope: &mut HashMap<u64, LogicalProperties>,
            props: &LogicalProperties,
            producer_infallible: bool,
        ) -> Option<Expr> {
            let schema = plan.schema();
            if !producer_infallible
                && !super::predicate_pushdown::schema_has_unique_legacy_keys(&schema)
            {
                return None;
            }
            let mut unique = Vec::new();
            let mut unique_keys = Vec::new();
            let mut sites = Vec::with_capacity(consumers.len());
            let replay = Replay::new(&schema);
            let producer_index = replay.index();
            for site in consumers {
                if (!producer_infallible && site.truncated) || site.schema.len() != schema.len() {
                    return None;
                }
                let agrees = replay.matches(&site.schema);
                count_slot_fields(site.schema.len());
                let consumer_index = SchemaSlotIndex::new(&site.schema);
                let p = super::bindings::map_columns(&site.predicate?, |c| {
                    #[cfg(feature = "test-utils")]
                    TEST_CTE_REBOUND_COLUMNS.with(|count| count.set(count.get() + 1));
                    count_slot_fields(1);
                    let i = consumer_index.unique_slot(c)?;
                    if !agrees(i) {
                        return None;
                    }
                    // Rebinding must not enable a new filter below a fallible producer,
                    // except when the consumer carries fresh SSA ColumnIds with identical
                    // name, type, and nullability at the same positional slot.
                    if !producer_infallible {
                        let id = column_id(c)?;
                        count_slot_fields(2);
                        let exact_same_key = producer_index.unique_slot(c) == Some(i)
                            && producer_index.first_by_id(id) == Some(i)
                            && schema.field(i).column_id() == id;
                        let cf = site.schema.field(i);
                        let pf = schema.field(i);
                        let fresh_ssa = cf.column_id().is_bound()
                            && id == cf.column_id()
                            && producer_index.first_by_id(id).is_none()
                            && cf.name == pf.name
                            && cf.data_type == pf.data_type
                            && cf.nullable == pf.nullable;
                        if !exact_same_key && !fresh_ssa {
                            return None;
                        }
                    }
                    count_slot_fields(1);
                    producer_index.resolved_col_ref(i)
                })?;
                // One extra distinct predicate rules out building an OR. Domain
                // union is idempotent, so it can still consume all sites below.
                if unique.len() <= MAX_CTE_DISJUNCTS {
                    let key = ExprKey::with_index(&p, producer_index)?;
                    if !unique_keys.iter().any(|u| {
                        #[cfg(feature = "test-utils")]
                        TEST_CTE_DEDUP_COMPARISONS.with(|c| c.set(c.get() + 1));
                        u == &key
                    }) {
                        unique_keys.push(key);
                        unique.push(p.clone());
                    }
                }
                sites.push(p);
            }
            if unique.is_empty() {
                return None;
            }
            if unique.len() <= MAX_CTE_DISJUNCTS {
                unique.sort_by_cached_key(ToString::to_string);
            }
            fn is_implied(
                plan: &LogicalPlan,
                p: &Expr,
                scope: &mut HashMap<u64, LogicalProperties>,
                props: &LogicalProperties,
                index: &SchemaSlotIndex<'_>,
            ) -> bool {
                ProvenDomain::from_predicate_with_index(p, index)
                    .is_some_and(|(i, d)| props.domain(i).is_some_and(|old| old.is_subset_of(&d)))
                    || super::equivalence::enforced(plan, p, scope)
                        != super::equivalence::Enforced::No
            }
            let existing = super::predicate_pushdown::existing_filter_nodes(plan);
            if existing >= MAX_CTE_PREDICATE_NODES {
                return None;
            }
            let mut conditions = vec![];
            let mut condition_keys = std::collections::HashSet::new();
            let mut nodes = existing;
            let mut bytes = MAX_PROJECTED_PREDICATE_BYTES;
            let mut add = |bound: Expr, scope: &mut HashMap<u64, LogicalProperties>| -> bool {
                // The original predicate is a lower bound on projected work.
                // Skip rebinding oversized candidates even if a smaller one could fit.
                let separator = usize::from(nodes != 0);
                if nodes + separator + expr_node_count(&bound) > MAX_CTE_PREDICATE_NODES {
                    return nodes < MAX_CTE_PREDICATE_NODES;
                }
                let mut remaining = bytes;
                let size = projected_node_count(plan, &bound, &mut remaining) + separator;
                if nodes + size <= MAX_CTE_PREDICATE_NODES
                    && !is_implied(plan, &bound, scope, props, producer_index)
                    && ExprKey::with_index(&bound, producer_index)
                        .is_some_and(|k| condition_keys.insert(k))
                {
                    nodes += size;
                    bytes = remaining;
                    conditions.push(bound);
                }
                nodes < MAX_CTE_PREDICATE_NODES
            };
            fn has_prunable_aggregate(plan: &LogicalPlan) -> bool {
                match plan {
                    LogicalPlan::Aggregate {
                        grouping_sets,
                        default_groups,
                        input,
                        ..
                    } => {
                        !grouping_sets.is_empty()
                            || !default_groups.is_empty()
                            || has_prunable_aggregate(input)
                    }
                    LogicalPlan::Filter { input, .. }
                    | LogicalPlan::Project { input, .. }
                    | LogicalPlan::Sort { input, .. }
                    | LogicalPlan::Window { input, .. }
                    | LogicalPlan::Unnest { input, .. }
                    | LogicalPlan::WithCtes { body: input, .. } => has_prunable_aggregate(input),
                    LogicalPlan::Union { inputs, .. } => inputs.iter().any(has_prunable_aggregate),
                    LogicalPlan::Join { left, right, .. } => {
                        has_prunable_aggregate(left) || has_prunable_aggregate(right)
                    }
                    _ => false,
                }
            }
            let finalize_conditions = |mut conditions: Vec<Expr>| -> Option<Expr> {
                // Conjunctions can interact across a prunable Aggregate (for example `gid = 0`
                // pruning a grouping set and unlocking pushdown of a sibling OR through computed
                // projections). Verify the joint post-pushdown node budget once on the combined
                // conjunction when a prunable Aggregate is present.
                if conditions.len() > 1
                    && has_prunable_aggregate(plan)
                    && let Some(combined) = combine_conjunction(conditions.clone())
                {
                    let sep = usize::from(existing != 0);
                    let mut total_bytes = MAX_PROJECTED_PREDICATE_BYTES;
                    if existing + sep + projected_node_count(plan, &combined, &mut total_bytes)
                        > MAX_CTE_PREDICATE_NODES
                    {
                        let mut kept = Vec::with_capacity(conditions.len());
                        for cond in conditions {
                            let mut trial = kept.clone();
                            trial.push(cond.clone());
                            let mut trial_bytes = MAX_PROJECTED_PREDICATE_BYTES;
                            if let Some(expr) = combine_conjunction(trial)
                                && existing
                                    + sep
                                    + projected_node_count(plan, &expr, &mut trial_bytes)
                                    <= MAX_CTE_PREDICATE_NODES
                            {
                                kept.push(cond);
                            }
                        }
                        conditions = kept;
                    }
                }
                combine_conjunction(conditions)
            };
            if unique.len() == 1 {
                for term in split_conjunction(unique.pop().unwrap()) {
                    if !add(term, scope) {
                        break;
                    }
                }
                return finalize_conditions(conditions);
            }
            let common = if producer_infallible {
                const MAX_CTE_DOMAIN_RANGES: usize = 8;
                enum CteDomainAcc {
                    Exact(ProvenDomain),
                    Hull {
                        dt: DataType,
                        bounds: Option<(DomainCut, DomainCut)>,
                        may_be_null: bool,
                        may_be_nan: bool,
                    },
                }
                impl CteDomainAcc {
                    fn from_domain(d: ProvenDomain) -> Self {
                        if d.ranges().len() <= MAX_CTE_DOMAIN_RANGES {
                            Self::Exact(d)
                        } else {
                            let bounds = d
                                .ranges()
                                .first()
                                .zip(d.ranges().last())
                                .map(|(f, l)| (f.start().clone(), l.end().clone()));
                            Self::Hull {
                                dt: d.data_type().clone(),
                                bounds,
                                may_be_null: d.may_be_null(),
                                may_be_nan: d.may_be_nan(),
                            }
                        }
                    }

                    fn merge(&mut self, other: &ProvenDomain) {
                        if let Self::Exact(d) = self
                            && other.ranges().len() <= MAX_CTE_DOMAIN_RANGES
                        {
                            let merged = d.union(other);
                            if merged.ranges().len() <= MAX_CTE_DOMAIN_RANGES {
                                *d = merged;
                                return;
                            }
                            *self = Self::from_domain(merged);
                            return;
                        }
                        if let Self::Exact(d) = self {
                            let bounds = d
                                .ranges()
                                .first()
                                .zip(d.ranges().last())
                                .map(|(f, l)| (f.start().clone(), l.end().clone()));
                            *self = Self::Hull {
                                dt: d.data_type().clone(),
                                bounds,
                                may_be_null: d.may_be_null(),
                                may_be_nan: d.may_be_nan(),
                            };
                        }
                        if let Self::Hull {
                            bounds,
                            may_be_null,
                            may_be_nan,
                            ..
                        } = self
                        {
                            *may_be_null |= other.may_be_null();
                            *may_be_nan |= other.may_be_nan();
                            if let (Some(first), Some(last)) =
                                (other.ranges().first(), other.ranges().last())
                            {
                                match bounds {
                                    Some((lo, hi)) => {
                                        if first.start().cmp_cut(lo).is_lt() {
                                            *lo = first.start().clone();
                                        }
                                        if last.end().cmp_cut(hi).is_gt() {
                                            *hi = last.end().clone();
                                        }
                                    }
                                    None => {
                                        *bounds = Some((first.start().clone(), last.end().clone()));
                                    }
                                }
                            }
                        }
                    }

                    fn finish(self) -> ProvenDomain {
                        match self {
                            Self::Exact(d) => d,
                            Self::Hull {
                                dt,
                                bounds,
                                may_be_null,
                                may_be_nan,
                            } => {
                                let ranges = bounds
                                    .and_then(|(lo, hi)| ValueRange::new(lo, hi))
                                    .into_iter()
                                    .collect();
                                ValueDomain::try_from_parts(
                                    dt.clone(),
                                    ranges,
                                    may_be_null,
                                    may_be_nan,
                                )
                                .map(ProvenDomain::new)
                                .unwrap_or_else(|_| ProvenDomain::all(dt))
                            }
                        }
                    }
                }
                let mut domains = sites.into_iter().map(|site| {
                    let mut site_domains = BTreeMap::<usize, ProvenDomain>::new();
                    for term in split_conjunction(site) {
                        if let Some((i, d)) =
                            ProvenDomain::from_predicate_with_index(&term, producer_index)
                        {
                            let d = widen_domain(d, MAX_CTE_DOMAIN_RANGES);
                            site_domains
                                .entry(i)
                                .and_modify(|old| {
                                    #[cfg(feature = "test-utils")]
                                    TEST_CTE_SITE_INTERVALS.with(|c| {
                                        c.set(c.get() + old.ranges().len() + d.ranges().len());
                                    });
                                    *old = widen_domain(old.intersect(&d), MAX_CTE_DOMAIN_RANGES);
                                })
                                .or_insert(d);
                        }
                    }
                    site_domains
                });
                let mut common: BTreeMap<usize, CteDomainAcc> = domains
                    .next()?
                    .into_iter()
                    .map(|(i, d)| (i, CteDomainAcc::from_domain(d)))
                    .collect();
                for site in domains {
                    common.retain(|i, acc| {
                        let Some(other) = site.get(i) else {
                            return false;
                        };
                        acc.merge(other);
                        true
                    });
                }
                common
                    .into_iter()
                    .map(|(i, acc)| (i, acc.finish()))
                    .collect()
            } else {
                BTreeMap::new()
            };
            let mut has_budget = true;
            if unique.len() <= MAX_CTE_DISJUNCTS
                && let Some(or) = unique.into_iter().reduce(Expr::or)
                // A large OR can still supply small per-column predicates. Avoid
                // rebuilding its entire domain just to test the oversized OR.
                && (expr_node_count(&or) > MAX_CTE_PREDICATE_NODES
                    || !is_implied(plan, &or, scope, props, producer_index))
            {
                if expr_node_count(&or) <= MAX_CTE_PREDICATE_NODES {
                    has_budget = add(or.clone(), scope);
                }
                if has_budget {
                    for bound in super::disjunction::column_side_predicates(
                        &or,
                        &schema,
                        producer_infallible,
                        MAX_CTE_PREDICATE_NODES * MAX_CTE_DISJUNCTS,
                    ) {
                        has_budget = add(bound, scope);
                        if !has_budget {
                            break;
                        }
                    }
                }
            }
            for (i, domain) in common {
                if !has_budget {
                    break;
                }
                count_slot_fields(1);
                let Some(col) = producer_index.resolved_col_ref(i) else {
                    continue;
                };
                for bound in super::equivalence::domain_bounds(col, &domain) {
                    has_budget = add(bound, scope);
                    if !has_budget {
                        break;
                    }
                }
            }
            finalize_conditions(conditions)
        }

        struct PushSharedOut {
            plan: Transformed<LogicalPlan>,
            uses: UseMap,
        }
        fn merge_uses(dst: &mut UseMap, mut src: UseMap) {
            if src.len() > dst.len() {
                std::mem::swap(dst, &mut src);
            }
            for (id, mut list) in src {
                match dst.entry(id) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(list);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let existing = o.get_mut();
                        if list.len() > existing.len() {
                            std::mem::swap(existing, &mut list);
                        }
                        existing.append(&mut list);
                    }
                }
            }
        }

        fn build_props_scope(
            scope: ScopeId,
            env: &CteEnv<'_>,
            memo: &mut PlanMemo,
            visible_ids: &[u64],
        ) -> HashMap<u64, LogicalProperties> {
            let mut out = HashMap::new();
            for &cid in visible_ids {
                if let Some((pid, sid)) = memo.resolve_cte(scope, cid)
                    && let Some((def_plan, def_env)) = env.resolve(pid, sid)
                {
                    let mut p = (*memo.properties_with_env(def_plan, pid, sid, def_env)).clone();
                    p.infallible |=
                        crate::algebra::plan_is_infallible_memo(def_plan, pid, sid, def_env, memo);
                    out.insert(cid, p);
                }
            }
            out
        }

        #[stacksafe::stacksafe]
        #[expect(
            clippy::too_many_arguments,
            reason = "Threads PlanId, ScopeId, CteEnv, and PlanMemo for lazy CTE property lookup"
        )]
        fn push_shared(
            mut plan: LogicalPlan,
            orig_id: PlanId,
            scope: ScopeId,
            env: &CteEnv<'_>,
            visible_ids: &[u64],
            mut restrictions: Vec<Expr>,
            mut split_truncated: bool,
            mut fallible_above: bool,
            memo: &mut PlanMemo,
        ) -> Result<PushSharedOut, goose_ir::IrError> {
            let features = memo.features_of(orig_id);
            if !features
                .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                return Ok(PushSharedOut {
                    plan: Transformed::no(plan),
                    uses: UseMap::new(),
                });
            }
            let can_memo_skip = visible_ids.is_empty()
                && restrictions.is_empty()
                && !split_truncated
                && !fallible_above
                && matches!(&plan, LogicalPlan::WithCtes { .. });
            if can_memo_skip
                && memo.is_subtree_fixed(orig_id, ScopeId::EMPTY, crate::SUBTREE_SHARED_CTE_FILTERS)
            {
                return Ok(PushSharedOut {
                    plan: Transformed::no(plan),
                    uses: UseMap::new(),
                });
            }
            let mut sub_uses = UseMap::new();
            if features.intersects(PlanFeatures::HAS_SUBQUERY_OR_OUTER) {
                visit_direct_subqueries(&plan, &mut |sub| {
                    collect(sub, vec![], false, false, &mut sub_uses);
                });
            }

            if let LogicalPlan::CteRef { id, schema } = &plan {
                sub_uses.entry(*id).or_default().push(Consumer {
                    schema: Arc::new(schema.clone()),
                    predicate: combine_conjunction(restrictions),
                    truncated: split_truncated || fallible_above,
                });
                return Ok(PushSharedOut {
                    plan: Transformed::no(plan),
                    uses: sub_uses,
                });
            }

            if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
                let orig_children: Vec<PlanId> = memo.child_ids_of(orig_id).to_vec();
                let mut changed = false;
                let mut per_cte_uses = Vec::with_capacity(ctes.len());
                let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
                let mut cur_scope = scope;
                let mut cur_visible = visible_ids.to_vec();
                for (i, &c_orig) in orig_children.iter().enumerate().take(ctes.len()) {
                    let (prev, rest) = ctes.split_at_mut(i);
                    let cte = &mut rest[0];
                    let def_scope = memo.mask_scope(cur_scope, cte.id);
                    let prev_defs: Vec<_> = prev
                        .iter()
                        .zip(&def_meta)
                        .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                        .collect();
                    let child_env = CteEnv::push_defs(env, prev_defs);
                    let out = push_shared(
                        cte.plan.take(),
                        c_orig,
                        def_scope,
                        &child_env,
                        &cur_visible,
                        vec![],
                        false,
                        false,
                        memo,
                    )?;
                    let c_id = if out.plan.transformed {
                        changed = true;
                        memo.intern(&out.plan.data)
                    } else {
                        c_orig
                    };
                    cte.plan = out.plan.data;
                    cur_scope = memo.extend_scope(cur_scope, cte.id, c_id, def_scope);
                    if !cur_visible.contains(&cte.id) {
                        cur_visible.push(cte.id);
                    }
                    def_meta.push((cte.id, c_id, def_scope));
                    per_cte_uses.push(out.uses);
                }
                let all_defs: Vec<_> = ctes
                    .iter()
                    .zip(&def_meta)
                    .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                    .collect();
                let body_env = CteEnv::push_defs(env, all_defs);
                let body_orig = orig_children[ctes.len()];
                let body_out = push_shared(
                    body.take(),
                    body_orig,
                    cur_scope,
                    &body_env,
                    &cur_visible,
                    restrictions,
                    split_truncated,
                    fallible_above,
                    memo,
                )?;
                **body = body_out.plan.data;
                changed |= body_out.plan.transformed;
                let mut uses = body_out.uses;
                for i in (0..ctes.len()).rev() {
                    let cte_uses = std::mem::take(&mut per_cte_uses[i]);
                    let (prev, rest) = ctes.split_at_mut(i);
                    let cte = &mut rest[0];
                    let (_, def_id, def_scope) = def_meta[i];
                    let mut cte_changed = false;
                    if let Some(list) = uses.remove(&cte.id)
                        && !list.is_empty()
                        && list.iter().all(|site| site.predicate.is_some())
                    {
                        let prev_defs: Vec<_> = prev
                            .iter()
                            .zip(&def_meta[..i])
                            .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                            .collect();
                        let child_env = CteEnv::push_defs(env, prev_defs);
                        let producer_safe = crate::algebra::plan_is_infallible_memo(
                            &cte.plan, def_id, def_scope, &child_env, memo,
                        );
                        let producer_props =
                            memo.properties_with_env(&cte.plan, def_id, def_scope, &child_env);
                        let producer_infallible = producer_props.infallible || producer_safe;
                        if (!cte.materialized && list.len() >= 2) || producer_infallible {
                            let mut prop_scope = if memo.features_of(def_id).intersects(
                                PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
                            ) {
                                build_props_scope(def_scope, &child_env, memo, &cur_visible)
                            } else {
                                HashMap::new()
                            };
                            if let Some(pred) = restriction(
                                &cte.plan,
                                list,
                                &mut prop_scope,
                                &producer_props,
                                producer_infallible,
                            ) && expr_is_infallible(&pred, Some(&cte.plan.schema_ref()))
                            {
                                let mut candidate = cte.plan.clone();
                                if super::predicate_pushdown::push_implied(&mut candidate, pred)?
                                    && super::predicate_pushdown::existing_filter_nodes(&candidate)
                                        <= MAX_CTE_PREDICATE_NODES
                                {
                                    cte.plan = candidate;
                                    changed = true;
                                    cte_changed = true;
                                }
                            }
                        }
                    }
                    if cte_changed {
                        collect(&cte.plan, vec![], false, false, &mut uses);
                    } else {
                        merge_uses(&mut uses, cte_uses);
                    }
                }
                merge_uses(&mut uses, sub_uses);
                if !changed && can_memo_skip {
                    memo.mark_subtree_fixed(
                        orig_id,
                        ScopeId::EMPTY,
                        crate::SUBTREE_SHARED_CTE_FILTERS,
                    );
                }
                return Ok(PushSharedOut {
                    plan: Transformed {
                        data: plan,
                        transformed: changed,
                    },
                    uses,
                });
            }

            let mut child_buf = [orig_id; 2];
            let mut child_vec: Vec<PlanId> = Vec::new();
            let orig_slice = memo.child_ids_of(orig_id);
            let num_children = orig_slice.len();
            if num_children <= 2 {
                child_buf[..num_children].copy_from_slice(orig_slice);
            } else {
                child_vec.extend_from_slice(orig_slice);
            }
            let orig_children: &[PlanId] = if num_children <= 2 {
                &child_buf[..num_children]
            } else {
                &child_vec
            };
            let (child_restrictions, child_split, child_fallible) = match &plan {
                LogicalPlan::Filter { input, predicate } => {
                    filter_restrictions(
                        input,
                        predicate,
                        &mut restrictions,
                        &mut split_truncated,
                        &mut fallible_above,
                    );
                    (restrictions, split_truncated, fallible_above)
                }
                LogicalPlan::Project { exprs, schema, .. } => {
                    if fallible_above && restrictions.is_empty() {
                        (vec![], split_truncated, true)
                    } else {
                        let source = memo.schema_of(orig_children[0]);
                        if !exprs.iter().all(|e| expr_is_infallible(e, Some(&source))) {
                            (vec![], split_truncated || !restrictions.is_empty(), true)
                        } else {
                            let before_len = restrictions.len();
                            let translated = project_restrictions(&restrictions, schema, exprs);
                            let dropped = translated.len() < before_len;
                            (translated, split_truncated || dropped, fallible_above)
                        }
                    }
                }
                LogicalPlan::Window { window_exprs, .. } => {
                    let can_split = !window_exprs.is_empty()
                        && window_exprs.iter().all(|w| !w.partition_by.is_empty());
                    (
                        vec![],
                        split_truncated || (can_split && !restrictions.is_empty()),
                        fallible_above,
                    )
                }
                LogicalPlan::Sort { .. }
                | LogicalPlan::Limit { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Unnest { .. }
                | LogicalPlan::Union { .. } => (
                    vec![],
                    split_truncated || !restrictions.is_empty(),
                    fallible_above,
                ),
                _ => (vec![], split_truncated, false),
            };
            let mut single_restrictions = Some(child_restrictions);
            let mut uses = sub_uses;
            let mut child_idx = 0usize;
            let children = goose_ir::map_plan_children(plan, |child| {
                let cid = orig_children[child_idx];
                child_idx += 1;
                let r = single_restrictions.take().unwrap_or_default();
                let out = push_shared(
                    child,
                    cid,
                    scope,
                    env,
                    visible_ids,
                    r,
                    child_split,
                    child_fallible,
                    memo,
                )?;
                merge_uses(&mut uses, out.uses);
                Ok(out.plan)
            })?;
            Ok(PushSharedOut {
                plan: children,
                uses,
            })
        }

        let empty_env = CteEnv::empty();
        let next = push_shared(
            plan,
            root_id,
            ScopeId::EMPTY,
            &empty_env,
            &[],
            vec![],
            false,
            false,
            memo,
        )?;
        let out_id = (!next.plan.transformed).then_some(root_id);
        Ok((next.plan.data, next.plan.transformed, out_id))
    }
}
