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

//! Pushes common consumer filter restrictions back into shared CTE producers.

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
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
use goose_ir::split_conjunction;

use super::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use super::predicate_pushdown::predicate_bytes;
use crate::OptimizerRule;
use crate::support::bindings::ExprKey;
use crate::support::bindings::column_id;
use crate::support::bindings::count_slot_fields;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::single_slot;
use crate::support::bindings::slot;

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
use test_counters::TEST_CTE_COLLECT_NODES;
#[cfg(feature = "test-utils")]
use test_counters::TEST_CTE_DEDUP_COMPARISONS;
#[cfg(feature = "test-utils")]
use test_counters::TEST_CTE_REBOUND_COLUMNS;
#[cfg(feature = "test-utils")]
use test_counters::TEST_CTE_SITE_INTERVALS;
#[cfg(feature = "test-utils")]
use test_counters::TEST_REPLAY_FIELDS;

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

    fn builtin_id(&self) -> Option<crate::BuiltinRuleId> {
        Some(crate::BuiltinRuleId::SharedCteFilters)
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
            p.visit_direct_subqueries(&mut |sub| collect(sub, vec![], false, false, m));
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
                                        if let Some(p) =
                                            crate::support::disjunction::side_predicate_by(
                                                &c,
                                                &plan_schema,
                                                |e| {
                                                    columns.side(e)
                                                        == super::predicate_pushdown::JoinSide::Left
                                                },
                                            )
                                        {
                                            left_parts.push(p);
                                        }
                                        if let Some(p) =
                                            crate::support::disjunction::side_predicate_by(
                                                &c,
                                                &plan_schema,
                                                |e| {
                                                    columns.side(e)
                                                    == super::predicate_pushdown::JoinSide::Right
                                                },
                                            )
                                        {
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
                let p = crate::support::bindings::map_columns(&site.predicate?, |c| {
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
                    LogicalPlan::WithCtes { body, .. } => has_prunable_aggregate(body),
                    _ => plan.children().into_iter().any(has_prunable_aggregate),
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
                    fn to_hull(d: &ProvenDomain) -> Self {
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

                    fn from_domain(d: ProvenDomain) -> Self {
                        if d.ranges().len() <= MAX_CTE_DOMAIN_RANGES {
                            Self::Exact(d)
                        } else {
                            Self::to_hull(&d)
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
                            *self = Self::to_hull(d);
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
                    for bound in crate::support::disjunction::column_side_predicates(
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

        #[derive(Default)]
        struct RestrictionState {
            predicates: Vec<Expr>,
            split_truncated: bool,
            fallible_above: bool,
        }

        struct SharedPushCtx<'a> {
            memo: &'a mut PlanMemo,
        }

        impl SharedPushCtx<'_> {
            #[stacksafe::stacksafe]
            fn push_shared(
                &mut self,
                mut plan: LogicalPlan,
                orig_id: PlanId,
                scope: ScopeId,
                env: &CteEnv<'_>,
                visible_ids: &[u64],
                mut state: RestrictionState,
            ) -> Result<PushSharedOut, goose_ir::IrError> {
                let features = self.memo.features_of(orig_id);
                if !features
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
                {
                    return Ok(PushSharedOut {
                        plan: Transformed::no(plan),
                        uses: UseMap::new(),
                    });
                }
                let can_memo_skip = visible_ids.is_empty()
                    && state.predicates.is_empty()
                    && !state.split_truncated
                    && !state.fallible_above
                    && matches!(&plan, LogicalPlan::WithCtes { .. });
                if can_memo_skip
                    && self.memo.is_subtree_fixed(
                        orig_id,
                        ScopeId::EMPTY,
                        crate::SUBTREE_SHARED_CTE_FILTERS,
                    )
                {
                    return Ok(PushSharedOut {
                        plan: Transformed::no(plan),
                        uses: UseMap::new(),
                    });
                }
                let mut sub_uses = UseMap::new();
                if features.intersects(PlanFeatures::HAS_SUBQUERY_OR_OUTER) {
                    plan.visit_direct_subqueries(&mut |sub| {
                        collect(sub, vec![], false, false, &mut sub_uses);
                    });
                }

                if let LogicalPlan::CteRef { id, schema } = &plan {
                    sub_uses.entry(*id).or_default().push(Consumer {
                        schema: Arc::new(schema.clone()),
                        predicate: combine_conjunction(state.predicates),
                        truncated: state.split_truncated || state.fallible_above,
                    });
                    return Ok(PushSharedOut {
                        plan: Transformed::no(plan),
                        uses: sub_uses,
                    });
                }

                if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
                    let orig_children: Vec<PlanId> = self.memo.child_ids_of(orig_id).to_vec();
                    let mut changed = false;
                    let mut per_cte_uses = Vec::with_capacity(ctes.len());
                    let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
                    let mut cur_scope = scope;
                    let mut cur_visible = visible_ids.to_vec();
                    for (i, &c_orig) in orig_children.iter().enumerate().take(ctes.len()) {
                        let (prev, rest) = ctes.split_at_mut(i);
                        let cte = &mut rest[0];
                        let def_scope = self.memo.mask_scope(cur_scope, cte.id);
                        let prev_defs: Vec<_> = prev
                            .iter()
                            .zip(&def_meta)
                            .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                            .collect();
                        let child_env = CteEnv::push_defs(env, prev_defs);
                        let out = self.push_shared(
                            cte.plan.take(),
                            c_orig,
                            def_scope,
                            &child_env,
                            &cur_visible,
                            RestrictionState::default(),
                        )?;
                        let c_id = if out.plan.transformed {
                            changed = true;
                            self.memo.intern(&out.plan.data)
                        } else {
                            c_orig
                        };
                        cte.plan = out.plan.data;
                        cur_scope = self.memo.extend_scope(cur_scope, cte.id, c_id, def_scope);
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
                    let body_out = self.push_shared(
                        body.take(),
                        body_orig,
                        cur_scope,
                        &body_env,
                        &cur_visible,
                        state,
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
                                &cte.plan, def_id, def_scope, &child_env, self.memo,
                            );
                            let producer_props = self
                                .memo
                                .properties_with_env(&cte.plan, def_id, def_scope, &child_env);
                            let producer_infallible = producer_props.infallible || producer_safe;
                            if (!cte.materialized && list.len() >= 2) || producer_infallible {
                                let mut prop_scope = if self.memo.features_of(def_id).intersects(
                                    PlanFeatures::HAS_CTE
                                        .union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
                                ) {
                                    build_props_scope(
                                        def_scope,
                                        &child_env,
                                        self.memo,
                                        &cur_visible,
                                    )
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
                                    if super::predicate_pushdown::push_implied(
                                        &mut candidate,
                                        pred,
                                    )? && super::predicate_pushdown::existing_filter_nodes(
                                        &candidate,
                                    ) <= MAX_CTE_PREDICATE_NODES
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
                        self.memo.mark_subtree_fixed(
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
                let orig_slice = self.memo.child_ids_of(orig_id);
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
                            &mut state.predicates,
                            &mut state.split_truncated,
                            &mut state.fallible_above,
                        );
                        (
                            state.predicates,
                            state.split_truncated,
                            state.fallible_above,
                        )
                    }
                    LogicalPlan::Project { exprs, schema, .. } => {
                        if state.fallible_above && state.predicates.is_empty() {
                            (vec![], state.split_truncated, true)
                        } else {
                            let source = self.memo.schema_of(orig_children[0]);
                            if !exprs.iter().all(|e| expr_is_infallible(e, Some(&source))) {
                                (
                                    vec![],
                                    state.split_truncated || !state.predicates.is_empty(),
                                    true,
                                )
                            } else {
                                let before_len = state.predicates.len();
                                let translated =
                                    project_restrictions(&state.predicates, schema, exprs);
                                let dropped = translated.len() < before_len;
                                (
                                    translated,
                                    state.split_truncated || dropped,
                                    state.fallible_above,
                                )
                            }
                        }
                    }
                    LogicalPlan::Window { window_exprs, .. } => {
                        let can_split = !window_exprs.is_empty()
                            && window_exprs.iter().all(|w| !w.partition_by.is_empty());
                        (
                            vec![],
                            state.split_truncated || (can_split && !state.predicates.is_empty()),
                            state.fallible_above,
                        )
                    }
                    LogicalPlan::Sort { .. }
                    | LogicalPlan::Limit { .. }
                    | LogicalPlan::Aggregate { .. }
                    | LogicalPlan::Unnest { .. }
                    | LogicalPlan::Union { .. } => (
                        vec![],
                        state.split_truncated || !state.predicates.is_empty(),
                        state.fallible_above,
                    ),
                    _ => (vec![], state.split_truncated, false),
                };
                let mut single_restrictions = Some(child_restrictions);
                let mut uses = sub_uses;
                let mut child_idx = 0usize;
                let children = goose_ir::map_plan_children(plan, |child| {
                    let cid = orig_children[child_idx];
                    child_idx += 1;
                    let r = single_restrictions.take().unwrap_or_default();
                    let out = self.push_shared(
                        child,
                        cid,
                        scope,
                        env,
                        visible_ids,
                        RestrictionState {
                            predicates: r,
                            split_truncated: child_split,
                            fallible_above: child_fallible,
                        },
                    )?;
                    merge_uses(&mut uses, out.uses);
                    Ok(out.plan)
                })?;
                Ok(PushSharedOut {
                    plan: children,
                    uses,
                })
            }
        }

        let empty_env = CteEnv::empty();
        let mut ctx = SharedPushCtx { memo };
        let next = ctx.push_shared(
            plan,
            root_id,
            ScopeId::EMPTY,
            &empty_env,
            &[],
            RestrictionState::default(),
        )?;
        let out_id = (!next.plan.transformed).then_some(root_id);
        Ok((next.plan.data, next.plan.transformed, out_id))
    }
}
