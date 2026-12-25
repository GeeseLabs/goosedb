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

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::SchemaSlotIndex;

use super::cte::Replay;
use crate::OptimizerRule;

/// Top-down column pruning: tracks required column keys (`ColumnId` when bound) from root to
/// leaves, pruning unused `Project` outputs and populating `TableScan.projection`.
pub struct ProjectionPruning;

impl OptimizerRule for ProjectionPruning {
    fn name(&self) -> &'static str {
        "ProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let mut memo = PlanMemo::new();
        let (plan, changed, _) = prune_output(plan, false, None, &mut memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let (plan, changed, _) = prune_output(plan, false, None, memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        prune_output(plan, false, Some(root_id), memo)
    }
}

/// Install narrow exchange payloads after join reordering reaches its fixed point.
/// Reordering can otherwise expand and rebuild the very same projection on each pass.
pub(crate) struct FinalProjectionPruning;

impl OptimizerRule for FinalProjectionPruning {
    fn name(&self) -> &'static str {
        "FinalProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let mut memo = PlanMemo::new();
        let (plan, changed, _) = prune_output(plan, true, None, &mut memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let (plan, changed, _) = prune_output(plan, true, None, memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
        prune_output(plan, true, Some(root_id), memo)
    }
}

fn prune_output(
    plan: LogicalPlan,
    join_payloads: bool,
    root_id: Option<PlanId>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
    let required = if let Some(id) = root_id {
        memo.schema_of(id)
            .fields
            .iter()
            .map(Field::column_id)
            .filter(|id| id.is_bound())
            .collect()
    } else {
        plan.schema_ref()
            .fields
            .iter()
            .map(Field::column_id)
            .filter(|id| id.is_bound())
            .collect()
    };
    prune_node_with_memo(plan, &required, join_payloads, root_id, memo)
}

#[cfg(feature = "test-utils")]
pub(crate) fn prune_node(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    join_payloads: bool,
) -> Result<(LogicalPlan, bool), IrError> {
    let mut memo = PlanMemo::new();
    let (plan, changed, _) = prune_node_with_memo(plan, required, join_payloads, None, &mut memo)?;
    Ok((plan, changed))
}

#[stacksafe::stacksafe]
fn contains_left_or_right_join(plan: &LogicalPlan) -> bool {
    if matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left | JoinType::Right),
            ..
        }
    ) {
        return true;
    }
    let mut found = false;
    let Ok(()) = plan.try_for_each_child(|child| {
        if !found && contains_left_or_right_join(child) {
            found = true;
        }
        Ok::<_, std::convert::Infallible>(())
    });
    found
}

fn prune_node_with_memo(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    join_payloads: bool,
    root_id: Option<PlanId>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
    let features = root_id.map(|id| memo.features_of(id));
    let has_cte = features.map_or_else(
        || super::cte::contains_cte(&plan),
        |f| f.intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER)),
    );
    let mut uses = CteUses::default();
    if has_cte {
        // Read-only walk records consumer requirements across all shared CTE references
        // without cloning or rebuilding the plan tree.
        collect_cte_uses_memo(&plan, required, &mut uses, root_id, Some(memo))?;
    }
    let track_cte_facts = match features {
        Some(f)
            if !f.intersects(
                PlanFeatures::HAS_NON_INNER_JOIN.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
            ) =>
        {
            false
        }
        _ => contains_left_or_right_join(&plan),
    };
    let state = PruneState {
        join_payloads,
        uses: uses.slots,
        projections: HashMap::new(),
        scope: ScopeId::EMPTY,
        track_cte_facts,
    };
    prune_with_id(plan, required, &state, root_id, memo)
}

pub(crate) mod types {
    use super::*;

    #[derive(Default)]
    pub struct CteUses<'a> {
        pub slots: HashMap<u64, HashSet<usize>>,
        pub consumers: HashMap<u64, Vec<&'a Schema>>,
    }
}
use types::*;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_CTE_USE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PRUNE_FIELD_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PRUNE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

// Count full scans at their width and each indexed probe at unit cost.
fn count_fields(_n: usize) {
    #[cfg(feature = "test-utils")]
    TEST_PRUNE_FIELD_COMPARISONS.set(TEST_PRUNE_FIELD_COMPARISONS.get() + _n);
}

fn slot_index(schema: &Schema) -> SchemaSlotIndex<'_> {
    count_fields(schema.len());
    SchemaSlotIndex::new(schema)
}

fn projection_refs(schema: &Schema, keep: &[usize]) -> Option<Vec<Expr>> {
    let index = slot_index(schema);
    keep.iter()
        .map(|&i| {
            count_fields(1);
            index.resolved_col_ref(i)
        })
        .collect()
}

fn required_indices(schema: &Schema, required: &HashSet<ColumnId>) -> Vec<usize> {
    count_fields(schema.len());
    schema.required_indices(required)
}

fn producer_keys(schema: &Schema, slots: Option<&HashSet<usize>>) -> HashSet<ColumnId> {
    count_fields(schema.len());
    schema
        .fields
        .iter()
        .enumerate()
        .filter(|(i, _)| slots.is_none_or(|s| s.contains(i)))
        .map(|(_, f)| f.column_id())
        .filter(|id| id.is_bound())
        .collect()
}

#[derive(Clone)]
struct PruneState {
    join_payloads: bool,
    uses: HashMap<u64, HashSet<usize>>,
    projections: HashMap<u64, Vec<usize>>,
    scope: ScopeId,
    track_cte_facts: bool,
}

fn window_keep_flags(
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
    schema: &Schema,
    required: &HashSet<ColumnId>,
) -> Vec<bool> {
    let base_len = schema.len().saturating_sub(window_exprs.len());
    let win_required = |idx: usize, w: &goose_ir::WindowExpr| {
        window_may_fail(w, schema)
            || schema
                .fields
                .get(base_len + idx)
                .is_some_and(|f| required.contains(&f.column_id()))
    };
    let selected = window_exprs
        .iter()
        .enumerate()
        .filter(|(idx, w)| win_required(*idx, w))
        .map(|(_, w)| w);
    let retain_all = partition_limit.is_some()
        && goose_ir::WindowExpr::prefix_function(window_exprs)
            != goose_ir::WindowExpr::prefix_function(selected);
    if retain_all {
        vec![true; window_exprs.len()]
    } else {
        window_exprs
            .iter()
            .enumerate()
            .map(|(idx, w)| win_required(idx, w))
            .collect()
    }
}

/// An unused output that can raise an error still decides whether the query fails,
/// so pruning keeps it.
fn may_fail(expr: &Expr, input: &Schema) -> bool {
    !goose_function::expr_is_infallible(expr, Some(input))
}

/// Whether pruning keeps a projection output. Shared CTE consumers and the
/// rewrite itself must agree, or a kept output would read a pruned column.
fn keeps_projection(
    expr: &Expr,
    field: &goose_ir::Field,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> bool {
    required.contains(&field.column_id()) || may_fail(expr, input)
}

/// Whether pruning keeps an aggregate output; see [`keeps_projection`].
fn keeps_aggregate(
    agg: &Expr,
    field: &goose_ir::Field,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> bool {
    required.contains(&field.column_id()) || aggregate_inputs_may_fail(agg, input)
}

/// Whether an unused aggregate reads an input expression that can fail. The
/// interpreter evaluates those inputs for every row the aggregate consumes.
fn aggregate_inputs_may_fail(agg: &Expr, input: &Schema) -> bool {
    match agg {
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|key| &key.expr))
            .any(|e| may_fail(e, input)),
        other => may_fail(other, input),
    }
}

/// Whether an unused window function reads an input expression that can fail.
fn window_may_fail(w: &goose_ir::WindowExpr, schema: &Schema) -> bool {
    w.expressions().any(|e| may_fail(e, schema))
}

fn required_for<'a>(
    input: &LogicalPlan,
    mut keys: HashSet<ColumnId>,
    expressions: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<ColumnId> {
    add_required_keys(&input.schema_ref(), &mut keys, expressions);
    keys
}

// Evaluation uses the first matching slot, even if a duplicate would prevent
// synthesizing a new reference. Share one index across all projection outputs.
fn add_required_keys<'a>(
    schema: &Schema,
    keys: &mut HashSet<ColumnId>,
    expressions: impl IntoIterator<Item = &'a Expr>,
) {
    let mut all_bound: Option<bool> = None;
    let mut index = None;
    for expr in expressions {
        expr.any_expr(&mut |node| {
            match node {
                Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } => {
                    if id.is_bound()
                        && *all_bound.get_or_insert_with(|| {
                            count_fields(schema.len());
                            schema.fields.iter().all(|f| f.column_id().is_bound())
                        })
                    {
                        count_fields(1);
                        keys.insert(*id);
                    } else {
                        let index = index.get_or_insert_with(|| slot_index(schema));
                        count_fields(1);
                        let resolved = index
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .map_or(*id, |i| schema.field(i).column_id());
                        if resolved.is_bound() {
                            keys.insert(resolved);
                        }
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_ids_in(1, schema, keys);
                }
                _ => {}
            }
            false
        });
    }
}

// Positional consumers still need a common row layout under COUNT(*).
fn narrowest_slot(schema: &Schema) -> Option<usize> {
    count_fields(schema.len());
    (0..schema.len()).min_by_key(|&i| schema.field(i).data_type.nominal_byte_width())
}

fn narrow_union_indices(
    inputs: &[LogicalPlan],
    schema: &Schema,
    required: &HashSet<ColumnId>,
) -> Option<Vec<usize>> {
    let keep = required_indices(schema, required);
    if keep.len() >= schema.len() || schema.len() <= 1 {
        return None;
    }
    if inputs.iter().any(|p| p.schema_ref().len() != schema.len()) {
        return None;
    }
    let schema_index = slot_index(schema);
    let slot_unique_in_schema = |i: usize| {
        count_fields(1);
        schema_index.unique_slot(&col_ref(schema.field(i))) == Some(i)
    };
    if keep.is_empty() {
        // Under COUNT(*), pick the narrowest slot that maps unambiguously in the
        // union output schema and every branch schema, ignoring discarded slots.
        count_fields(schema.len());
        let mut candidates: Vec<usize> = (0..schema.len())
            .filter(|&i| slot_unique_in_schema(i))
            .collect();
        candidates.sort_by_key(|&i| schema.field(i).data_type.nominal_byte_width());
        let branch_schemas: Vec<_> = inputs.iter().map(LogicalPlan::schema_ref).collect();
        let branch_indices: Vec<_> = branch_schemas.iter().map(|s| slot_index(s)).collect();
        let slot = candidates.into_iter().find(|&i| {
            branch_schemas.iter().zip(&branch_indices).all(|(s, idx)| {
                count_fields(1);
                idx.unique_slot(&col_ref(s.field(i))) == Some(i)
            })
        })?;
        return Some(vec![slot]);
    }
    let valid = keep.iter().all(|&i| slot_unique_in_schema(i))
        && inputs.iter().all(|p| {
            let s = p.schema_ref();
            let index = slot_index(&s);
            keep.iter().all(|&i| {
                count_fields(1);
                index.unique_slot(&col_ref(s.field(i))) == Some(i)
            })
        });
    valid.then_some(keep)
}

/// Input requirements for operators whose own schema and expressions need no rewrite.
fn passthrough_input<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
) -> Option<(&'a LogicalPlan, HashSet<ColumnId>)> {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            Some((input, required_for(input, required.clone(), [predicate])))
        }
        LogicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().chain(outer_on)),
        )),
        LogicalPlan::Sort { input, exprs } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().map(|e| &e.expr)),
        )),
        LogicalPlan::Limit { input, .. } => Some((input, required.clone())),
        _ => None,
    }
}

/// Fast path for `JoinKind::input_columns` that avoids `ls.merge(rs)` whenever all
/// column references in `condition` already carry bound `ColumnId`s (the common case).
fn join_input_columns(
    kind: &goose_ir::JoinKind,
    (ls, rs): (&Schema, &Schema),
    condition: Option<&Expr>,
    required: &HashSet<ColumnId>,
) -> (HashSet<ColumnId>, HashSet<ColumnId>) {
    let all_bound_cols = |expr: &Expr| {
        !expr.any_expr(&mut |node| match node {
            Expr::Column { id, .. } => !id.is_bound(),
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => true,
            _ => false,
        })
    };
    let fast_ok = condition.is_none_or(all_bound_cols)
        && match kind {
            goose_ir::JoinKind::Regular(_) => true,
            goose_ir::JoinKind::Asof(spec) => {
                all_bound_cols(&spec.left_time) && all_bound_cols(&spec.right_time)
            }
            goose_ir::JoinKind::MarkIn(spec) => {
                all_bound_cols(&spec.left_expr) && all_bound_cols(&spec.right_expr)
            }
        };
    if !fast_ok {
        return kind.input_columns((ls, rs), condition, required);
    }
    let mut join_req = required.clone();
    if matches!(kind, goose_ir::JoinKind::Regular(JoinType::Single))
        && let Some(f) = rs.fields.first()
    {
        let id = f.column_id();
        if id.is_bound() {
            join_req.insert(id);
        }
    }
    let mut collect_ids = |expr: &Expr| {
        expr.any_expr(&mut |node| {
            if let Expr::Column { id, .. } = node
                && id.is_bound()
            {
                join_req.insert(*id);
            }
            false
        });
    };
    match kind {
        goose_ir::JoinKind::Regular(_) => {}
        goose_ir::JoinKind::Asof(spec) => {
            collect_ids(&spec.left_time);
            collect_ids(&spec.right_time);
        }
        goose_ir::JoinKind::MarkIn(spec) => {
            collect_ids(&spec.left_expr);
            collect_ids(&spec.right_expr);
        }
    }
    if let Some(cond) = condition {
        collect_ids(cond);
    }
    let available = |schema: &Schema| {
        schema
            .fields
            .iter()
            .map(Field::column_id)
            .filter(|id| id.is_bound() && join_req.contains(id))
            .collect()
    };
    (available(ls), available(rs))
}

#[cfg(feature = "test-utils")]
pub(crate) fn collect_cte_uses<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
    found: &mut CteUses<'a>,
) -> Result<(), IrError> {
    collect_cte_uses_memo(plan, required, found, None, None)
}

#[stacksafe::stacksafe]
fn collect_cte_uses_memo<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
    found: &mut CteUses<'a>,
    orig_id: Option<PlanId>,
    memo: Option<&PlanMemo>,
) -> Result<(), IrError> {
    if let (Some(id), Some(m)) = (orig_id, memo)
        && !m
            .features_of(id)
            .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
    {
        return Ok(());
    }
    let child_ids = orig_id.and_then(|id| memo.map(|m| m.child_ids_of(id)));
    #[cfg(feature = "test-utils")]
    TEST_CTE_USE_VISITS.with(|c| c.set(c.get() + 1));
    if let Some((input, keys)) = passthrough_input(plan, required) {
        let cid = child_ids.and_then(|ids| ids.first().copied());
        return collect_cte_uses_memo(input, &keys, found, cid, memo);
    }
    let mut collect = |input: &'a LogicalPlan, required, cid: Option<PlanId>| {
        collect_cte_uses_memo(input, &required, found, cid, memo)
    };
    match plan {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let input_schema = input.schema_ref();
            count_fields(schema.len());
            let kept = exprs
                .iter()
                .zip(&schema.fields)
                .filter(|(expr, field)| keeps_projection(expr, field, required, &input_schema))
                .map(|(expr, _)| expr);
            let cid = child_ids.and_then(|ids| ids.first().copied());
            collect(input, required_for(input, HashSet::new(), kept), cid)
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema,
        } => {
            let flags = window_keep_flags(window_exprs, *partition_limit, schema, required);
            let exprs = window_exprs
                .iter()
                .zip(flags)
                .filter(|(_, keep)| *keep)
                .flat_map(|(w, _)| w.expressions());
            let cid = child_ids.and_then(|ids| ids.first().copied());
            collect(input, required_for(input, required.clone(), exprs), cid)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            let input_schema = input.schema_ref();
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            let kept = aggr_exprs
                .iter()
                .zip(schema.fields.iter().skip(key_count))
                .filter(|(agg, f)| keeps_aggregate(agg, f, required, &input_schema))
                .map(|(e, _)| e);
            let cid = child_ids.and_then(|ids| ids.first().copied());
            collect(
                input,
                required_for(input, HashSet::new(), group_exprs.iter().chain(kept)),
                cid,
            )
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let lid = child_ids.and_then(|ids| ids.first().copied());
            let rid = child_ids.and_then(|ids| ids.get(1).copied());
            let ls_arc = lid.and_then(|id| memo.map(|m| m.schema_of(id)));
            let rs_arc = rid.and_then(|id| memo.map(|m| m.schema_of(id)));
            let ls_ref = match &ls_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => left.schema_ref(),
            };
            let rs_ref = match &rs_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => right.schema_ref(),
            };
            let (left_req, right_req) =
                join_input_columns(kind, (&ls_ref, &rs_ref), condition.as_ref(), required);
            collect_cte_uses_memo(left, &left_req, found, lid, memo)?;
            collect_cte_uses_memo(right, &right_req, found, rid, memo)
        }
        LogicalPlan::CteRef { id, schema } => {
            found.consumers.entry(*id).or_default().push(schema);
            found
                .slots
                .entry(*id)
                .or_default()
                .extend(required_indices(schema, required));
            Ok(())
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let body_id = child_ids.and_then(|ids| ids.get(ctes.len()).copied());
            collect_cte_uses_memo(body, required, found, body_id, memo)?;
            for (idx, cte) in ctes.iter().enumerate().rev() {
                // Resolve the carrier once, after combining every use, so
                // dependencies see the same demand as the pruning pass.
                let schema = cte.plan.schema_ref();
                if let Some(slots) = found.slots.get_mut(&cte.id)
                    && slots.is_empty()
                {
                    slots.extend(narrowest_slot(&schema));
                }
                let mut wanted = producer_keys(&schema, found.slots.get(&cte.id));
                if let Some(consumers) = found.consumers.get(&cte.id) {
                    // Every reference receives the union of the retained slots,
                    // including duplicate producer keys and other sites' demands.
                    let keep = required_indices(&schema, &wanted);
                    let replay = Replay::new(&schema);
                    if keep.len() == schema.len() {
                        found.slots.remove(&cte.id);
                    } else if consumers.iter().any(|consumer| {
                        // Replay compares the layouts before consulting its key index.
                        count_fields(consumer.len());
                        consumer.len() != schema.len()
                            || !keep.iter().copied().all(replay.matches(consumer))
                    }) {
                        found.slots.remove(&cte.id);
                        wanted = producer_keys(&schema, None);
                    }
                }
                let cte_id = child_ids.and_then(|ids| ids.get(idx).copied());
                collect_cte_uses_memo(&cte.plan, &wanted, found, cte_id, memo)?;
            }
            Ok(())
        }
        LogicalPlan::Union { inputs, schema } => {
            let keep = narrow_union_indices(inputs, schema, required);
            for (idx, branch) in inputs.iter().enumerate() {
                let s = branch.schema_ref();
                count_fields(keep.as_ref().map_or(s.len(), Vec::len));
                let req: HashSet<ColumnId> = match &keep {
                    Some(indices) => indices
                        .iter()
                        .map(|&i| s.fields[i].column_id())
                        .filter(|id| id.is_bound())
                        .collect(),
                    None => s
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect(),
                };
                let bid = child_ids.and_then(|ids| ids.get(idx).copied());
                collect_cte_uses_memo(branch, &req, found, bid, memo)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Join keys and pushed scan predicates need input columns that need not travel to
/// the next join. Expose its actual payload width to the distribution cost model.
#[stacksafe::stacksafe]
fn prune_join_input(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    uses: &PruneState,
    orig_id: Option<PlanId>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
    let (plan, changed, inner_id) = prune_with_id(plan, required, uses, orig_id, memo)?;
    if uses.join_payloads
        && matches!(
            plan,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
                ..
            } | LogicalPlan::TableScan(_)
                | LogicalPlan::Filter { .. }
        )
    {
        let schema_arc = inner_id.map(|id| memo.schema_of(id));
        let schema = match &schema_arc {
            Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
            None => plan.schema_ref(),
        };
        let width = schema.len();
        let keep = required_indices(&schema, required);
        if !keep.is_empty()
            && keep.len() < width
            && let Some(exprs) = projection_refs(&schema, &keep)
        {
            let proj_schema = schema.project(&keep)?;
            drop(schema);
            let proj = LogicalPlan::Project {
                input: Box::new(plan),
                exprs,
                schema: proj_schema,
            };
            let out_id = inner_id.map(|cid| memo.intern_with_children(&proj, &[cid]));
            return Ok((proj, true, out_id));
        }
    }
    Ok((plan, changed, inner_id))
}

#[stacksafe::stacksafe]
fn prune_with_id(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    uses: &PruneState,
    orig_id: Option<PlanId>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
    let skip_tag = if uses.join_payloads {
        crate::SUBTREE_PRUNE_ALL_PAYLOAD
    } else {
        crate::SUBTREE_PRUNE_ALL_NORMAL
    };
    let can_memo_all = orig_id.is_some_and(|id| {
        !memo.features_of(id).intersects(
            PlanFeatures::HAS_CTE
                .union(PlanFeatures::HAS_SUBQUERY_OR_OUTER)
                .union(PlanFeatures::HAS_NON_INNER_JOIN),
        ) && {
            let s = memo.schema_of(id);
            !s.fields.is_empty()
                && s.fields
                    .iter()
                    .all(|f| f.id.is_bound() && required.contains(&f.id))
        }
    });
    if can_memo_all
        && let Some(id) = orig_id
        && memo.is_subtree_fixed(id, ScopeId::EMPTY, skip_tag)
    {
        return Ok((plan, false, Some(id)));
    }
    let (out, changed, out_id) = prune_inner(plan, required, uses, orig_id, memo)?;
    if !changed
        && can_memo_all
        && let Some(id) = orig_id
    {
        memo.mark_subtree_fixed(id, ScopeId::EMPTY, skip_tag);
    }
    Ok((out, changed, out_id))
}

#[stacksafe::stacksafe]
fn prune_inner(
    mut plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    uses: &PruneState,
    orig_id: Option<PlanId>,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool, Option<PlanId>), IrError> {
    #[cfg(feature = "test-utils")]
    TEST_PRUNE_VISITS.with(|c| c.set(c.get() + 1));
    let child_ids = orig_id.map(|id| memo.child_ids_of(id).to_vec());
    if let Some((_, keys)) = passthrough_input(&plan, required) {
        let mut idx = 0usize;
        let mut new_cids: Vec<PlanId> = Vec::with_capacity(child_ids.as_ref().map_or(0, Vec::len));
        let mut all_ids = orig_id.is_some();
        let result = goose_ir::map_plan_children(plan, |p| {
            let cid = child_ids.as_ref().and_then(|ids| ids.get(idx).copied());
            idx += 1;
            let (data, transformed, next_cid) = prune_with_id(p, &keys, uses, cid, memo)?;
            if let Some(id) = next_cid {
                new_cids.push(id);
            } else {
                all_ids = false;
            }
            Ok(goose_ir::Transformed { data, transformed })
        })?;
        let out_id = if !result.transformed {
            orig_id
        } else if all_ids {
            Some(memo.intern_with_children(&result.data, &new_cids))
        } else {
            None
        };
        return Ok((result.data, result.transformed, out_id));
    }
    match &mut plan {
        LogicalPlan::TableScan(spec) => {
            let owned_needed;
            let needed = if spec.filters.is_empty() {
                required
            } else {
                owned_needed = {
                    let mut n = required.clone();
                    add_required_keys(&spec.schema, &mut n, &spec.filters);
                    n
                };
                &owned_needed
            };
            // Scan filters bind against the full schema. A hidden filter column
            // must stay hidden or its ID could capture a parent's name fallback.
            if let Some(indices) = &mut spec.projection {
                let before = indices.len();
                count_fields(before);
                indices.retain(|&i| {
                    spec.schema
                        .fields
                        .get(i)
                        .is_none_or(|f| needed.contains(&f.column_id()))
                });
                let changed = indices.len() != before;
                let out_id = if changed {
                    orig_id.map(|_| memo.intern_with_children(&plan, &[]))
                } else {
                    orig_id
                };
                return Ok((plan, changed, out_id));
            }
            let indices = required_indices(&spec.schema, needed);
            let changed = indices.len() < spec.schema.len();
            spec.projection = changed.then_some(indices);
            let out_id = if changed {
                orig_id.map(|_| memo.intern_with_children(&plan, &[]))
            } else {
                orig_id
            };
            Ok((plan, changed, out_id))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let cid = child_ids.as_ref().and_then(|ids| ids.first().copied());
            let in_schema_arc = cid.map(|id| memo.schema_of(id));
            let input_schema = match &in_schema_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => input.schema_ref(),
            };
            count_fields(schema.len());
            let any_dropped = exprs
                .iter()
                .zip(schema.fields.iter())
                .any(|(expr, field)| !keeps_projection(expr, field, required, &input_schema));
            if !any_dropped {
                let mut child_req = HashSet::new();
                add_required_keys(&input_schema, &mut child_req, exprs.iter());
                drop(input_schema);
                let (new_input, child_changed, next_cid) =
                    prune_with_id(input.take(), &child_req, uses, cid, memo)?;
                **input = new_input;
                let out_id = if !child_changed {
                    orig_id
                } else {
                    next_cid.map(|ncid| memo.intern_with_children(&plan, &[ncid]))
                };
                return Ok((plan, child_changed, out_id));
            }
            let mut kept_exprs = Vec::with_capacity(exprs.len());
            let mut kept_fields = Vec::with_capacity(schema.len());
            for (expr, field) in exprs.iter().zip(schema.fields.iter()) {
                if keeps_projection(expr, field, required, &input_schema) {
                    kept_exprs.push(expr.clone());
                    kept_fields.push(field.clone());
                }
            }
            // A constant carries cardinality without keeping payloads alive under COUNT(*).
            let (final_exprs, final_schema, proj_changed) =
                if kept_exprs.is_empty() && !exprs.is_empty() {
                    let constant = vec![goose_ir::lit(true)];
                    let already_const = *exprs == constant
                        && schema.len() == 1
                        && schema.field(0).name == "__const"
                        && schema.field(0).data_type == goose_ir::DataType::Boolean
                        && !schema.field(0).nullable
                        && schema.field(0).column_id().is_bound();
                    if already_const {
                        (constant, schema.clone(), false)
                    } else {
                        let fields = Schema::new(vec![
                            goose_ir::Field::new("__const", goose_ir::DataType::Boolean, false)
                                .with_id(goose_ir::next_column_id()),
                        ]);
                        (constant, fields, true)
                    }
                } else {
                    (kept_exprs, Schema::new(kept_fields), true)
                };

            let mut child_req = HashSet::new();
            add_required_keys(&input_schema, &mut child_req, &final_exprs);
            drop(input_schema);
            let (new_input, child_changed, next_cid) =
                prune_with_id(input.take(), &child_req, uses, cid, memo)?;
            **input = new_input;
            *exprs = final_exprs;
            *schema = final_schema;
            let changed = proj_changed || child_changed;
            let out_id = if !changed {
                orig_id
            } else {
                next_cid.map(|ncid| memo.intern_with_children(&plan, &[ncid]))
            };
            Ok((plan, changed, out_id))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema: old_schema,
        } => {
            let before = window_exprs.len();
            let base_len = old_schema.len().saturating_sub(window_exprs.len());
            let old_win_meta: Vec<(String, goose_ir::ColumnId)> = (0..window_exprs.len())
                .map(|idx| {
                    old_schema.fields.get(base_len + idx).map_or_else(
                        || (String::new(), goose_ir::ColumnId::UNBOUND),
                        |f| (f.name.clone(), f.id),
                    )
                })
                .collect();
            let keep_flags =
                window_keep_flags(window_exprs, *partition_limit, old_schema, required);
            let mut kept_windows = Vec::with_capacity(window_exprs.len());
            let mut kept_win_meta = Vec::with_capacity(window_exprs.len());
            for ((w, meta), keep) in std::mem::take(window_exprs)
                .into_iter()
                .zip(old_win_meta)
                .zip(keep_flags)
            {
                if keep {
                    kept_windows.push(w);
                    kept_win_meta.push(meta);
                }
            }
            let cid = child_ids.as_ref().and_then(|ids| ids.first().copied());
            let in_schema_arc = cid.map(|id| memo.schema_of(id));
            let mut child_req = required.clone();
            match &in_schema_arc {
                Some(s) => add_required_keys(
                    s,
                    &mut child_req,
                    kept_windows.iter().flat_map(|w| w.expressions()),
                ),
                None => add_required_keys(
                    &input.schema_ref(),
                    &mut child_req,
                    kept_windows.iter().flat_map(|w| w.expressions()),
                ),
            }
            let (new_input, child_changed, next_cid) =
                prune_with_id(input.take(), &child_req, uses, cid, memo)?;
            if kept_windows.is_empty() {
                return Ok((new_input, true, next_cid));
            }
            let mut new_schema = match next_cid {
                Some(ncid) => (*memo.schema_of(ncid)).clone(),
                None => new_input.schema(),
            };
            let fields = kept_windows
                .iter()
                .zip(kept_win_meta)
                .map(|(w, (name, id))| Ok(w.field(name, &new_schema)?.with_id(id)))
                .collect::<Result<Vec<_>, IrError>>()?;
            new_schema.fields.extend(fields);
            let changed =
                child_changed || before != kept_windows.len() || new_schema != *old_schema;
            **input = new_input;
            *window_exprs = kept_windows;
            *old_schema = new_schema;
            let out_id = if !changed {
                orig_id
            } else {
                next_cid.map(|ncid| memo.intern_with_children(&plan, &[ncid]))
            };
            Ok((plan, changed, out_id))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            if schema.len() != key_count + aggr_exprs.len() {
                return Err(IrError::invalid_plan(
                    "Aggregate schema width differs from its expressions",
                ));
            }
            let original = aggr_exprs.len();
            let carrier_already = aggr_exprs.as_slice() == [goose_ir::count_star()]
                && group_exprs.is_empty()
                && grouping_sets.is_empty();
            let cid = child_ids.as_ref().and_then(|ids| ids.first().copied());
            let in_schema_arc = cid.map(|id| memo.schema_of(id));
            let input_schema = match &in_schema_arc {
                Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                None => input.schema_ref(),
            };
            let fields = schema.fields.split_off(key_count);
            let mut kept = Vec::new();
            for (agg, f) in std::mem::take(aggr_exprs).into_iter().zip(fields) {
                if keeps_aggregate(&agg, &f, required, &input_schema) {
                    kept.push(agg);
                    schema.fields.push(f);
                }
            }
            let mut changed = kept.len() != original;
            if group_exprs.is_empty() && grouping_sets.is_empty() && kept.is_empty() {
                // Keep a well-typed, one-row carrier even on empty input.
                let count = goose_ir::count_star();
                let f = count.to_field(&input_schema)?;
                changed = !carrier_already;
                schema.fields.push(f);
                kept.push(count);
            }
            *aggr_exprs = kept;
            let mut child_req = HashSet::new();
            add_required_keys(
                &input_schema,
                &mut child_req,
                group_exprs.iter().chain(aggr_exprs.iter()),
            );
            drop(input_schema);
            let (new_input, input_changed, next_cid) =
                prune_with_id(input.take(), &child_req, uses, cid, memo)?;
            **input = new_input;
            let any_changed = changed || input_changed;
            let out_id = if !any_changed {
                orig_id
            } else {
                next_cid.map(|ncid| memo.intern_with_children(&plan, &[ncid]))
            };
            Ok((plan, any_changed, out_id))
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            let lid = child_ids.as_ref().and_then(|ids| ids.first().copied());
            let rid = child_ids.as_ref().and_then(|ids| ids.get(1).copied());
            let ls_arc = lid.map(|id| memo.schema_of(id));
            let rs_arc = rid.map(|id| memo.schema_of(id));
            let (left_req, right_req) = {
                let ls_ref = match &ls_arc {
                    Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                    None => left.schema_ref(),
                };
                let rs_ref = match &rs_arc {
                    Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                    None => right.schema_ref(),
                };
                join_input_columns(kind, (&ls_ref, &rs_ref), condition.as_ref(), required)
            };
            if let goose_ir::JoinKind::Asof(asof) = kind {
                let (new_left, lc, next_lid) =
                    prune_with_id(left.take(), &left_req, uses, lid, memo)?;
                let (new_right, rc, next_rid) =
                    prune_with_id(right.take(), &right_req, uses, rid, memo)?;
                let new_schema = Schema::new(JoinType::from(asof.join_type).output_columns(
                    new_left.schema().fields,
                    new_right.schema().fields,
                    |f| f.nullable = true,
                ));
                let schema_changed = new_schema != *schema;
                **left = new_left;
                **right = new_right;
                *schema = new_schema;
                let any_changed = lc || rc || schema_changed;
                let out_id = if !any_changed {
                    orig_id
                } else if let (Some(nl), Some(nr)) = (next_lid, next_rid) {
                    Some(memo.intern_with_children(&plan, &[nl, nr]))
                } else {
                    None
                };
                return Ok((plan, any_changed, out_id));
            }
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof handled above");
            };

            let (new_left, lc, next_lid) =
                prune_join_input(left.take(), &left_req, uses, lid, memo)?;
            let (new_right, rc, next_rid) =
                prune_join_input(right.take(), &right_req, uses, rid, memo)?;
            if !lc
                && !rc
                && orig_id.is_some()
                && !matches!(join_type, JoinType::Left | JoinType::Right)
            {
                **left = new_left;
                **right = new_right;
                return Ok((plan, false, orig_id));
            }
            if matches!(join_type, JoinType::Left | JoinType::Right) {
                let ls_arc = next_lid.map(|nl| memo.schema_of(nl));
                let rs_arc = next_rid.map(|nr| memo.schema_of(nr));
                let ls_ref = match &ls_arc {
                    Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                    None => new_left.schema_ref(),
                };
                let rs_ref = match &rs_arc {
                    Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                    None => new_right.schema_ref(),
                };
                let preserve_left = join_type == JoinType::Left;
                let (kept, other, nullable, null_id): (
                    &Schema,
                    &Schema,
                    &LogicalPlan,
                    Option<PlanId>,
                ) = if preserve_left {
                    (&ls_ref, &rs_ref, &new_right, next_rid)
                } else {
                    (&rs_ref, &ls_ref, &new_left, next_lid)
                };
                let kept_index = slot_index(kept);
                let other_index = slot_index(other);
                if required.iter().all(|&k| {
                    kept_index.first_by_id(k).is_some() && other_index.first_by_id(k).is_none()
                }) {
                    let (on, filter) = super::bindings::split_join_condition_infallible(
                        condition.as_ref(),
                        &ls_ref,
                        &rs_ref,
                    );
                    if filter.as_ref().is_none_or(Expr::is_infallible) {
                        let keys = on
                            .iter()
                            .map(|(l, r)| {
                                let (key, unique) = if preserve_left { (l, r) } else { (r, l) };
                                if may_fail(key, kept)
                                    || key.data_type(kept).ok()? != unique.data_type(other).ok()?
                                {
                                    return None;
                                }
                                other_index.unique_slot(unique)
                            })
                            .collect::<Option<Vec<_>>>();
                        if keys.is_some_and(|k| {
                            let facts = if let Some(nid) = null_id {
                                memo.properties_for_id(nullable, nid, uses.scope)
                            } else {
                                memo.properties(nullable, uses.scope)
                            };
                            facts.infallible && facts.unique_on(&k)
                        }) {
                            drop(ls_ref);
                            drop(rs_ref);
                            let (preserved, pres_id) = if preserve_left {
                                (new_left, next_lid)
                            } else {
                                (new_right, next_rid)
                            };
                            let (pruned, _, out_id) =
                                prune_with_id(preserved, required, uses, pres_id, memo)?;
                            return Ok((pruned, true, out_id));
                        }
                    }
                }
            }
            if !lc && !rc && orig_id.is_some() {
                **left = new_left;
                **right = new_right;
                return Ok((plan, false, orig_id));
            }
            let ls = match next_lid {
                Some(nl) => (*memo.schema_of(nl)).clone(),
                None => new_left.schema(),
            };
            let rs = match next_rid {
                Some(nr) => (*memo.schema_of(nr)).clone(),
                None => new_right.schema(),
            };
            let mut fields = join_type.output_columns(ls.fields, rs.fields, |f| f.nullable = true);
            if join_type.appends_subquery_value() {
                fields.push(
                    schema
                        .fields
                        .last()
                        .ok_or_else(|| IrError::invalid_plan("Missing subquery join field"))?
                        .clone(),
                );
            }
            let new_schema = Schema::new(fields);
            let schema_changed = new_schema != *schema;
            **left = new_left;
            **right = new_right;
            *schema = new_schema;
            let any_changed = lc || rc || schema_changed;
            let out_id = if !any_changed {
                orig_id
            } else if let (Some(nl), Some(nr)) = (next_lid, next_rid) {
                Some(memo.intern_with_children(&plan, &[nl, nr]))
            } else {
                None
            };
            Ok((plan, any_changed, out_id))
        }
        LogicalPlan::CteRef { id, schema } => {
            if let Some(indices) = uses.projections.get(id) {
                *schema = schema.project(indices)?;
                let out_id = orig_id.map(|_| memo.intern_with_children(&plan, &[]));
                return Ok((plan, true, out_id));
            }
            Ok((plan, false, orig_id))
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut local = uses.clone();
            let mut changed = false;
            let num_ctes = ctes.len();
            let mut new_cids: Vec<PlanId> = Vec::with_capacity(num_ctes + 1);
            let mut all_ids = orig_id.is_some();
            for (idx, cte) in ctes.iter_mut().enumerate() {
                let outer_scope = local.scope;
                let def_scope = if local.track_cte_facts {
                    memo.mask_scope(outer_scope, cte.id)
                } else {
                    outer_scope
                };
                local.scope = def_scope;
                local.projections.remove(&cte.id);
                let def_orig = child_ids.as_ref().and_then(|ids| ids.get(idx).copied());
                let original = match def_orig {
                    Some(id) => (*memo.schema_of(id)).clone(),
                    None => cte.plan.schema(),
                };
                let wanted = producer_keys(&original, local.uses.get(&cte.id));
                let (mut child, child_changed, mut child_id) =
                    prune_with_id(cte.plan.take(), &wanted, &local, def_orig, memo)?;
                changed |= child_changed;
                let schema = match child_id {
                    Some(id) => (*memo.schema_of(id)).clone(),
                    None => child.schema(),
                };
                let keep = required_indices(&schema, &wanted);
                if !keep.is_empty()
                    && keep.len() < schema.len()
                    && let Some(exprs) = projection_refs(&schema, &keep)
                {
                    child = LogicalPlan::Project {
                        input: Box::new(child),
                        exprs,
                        schema: schema.project(&keep)?,
                    };
                    child_id = child_id.map(|cid| memo.intern_with_children(&child, &[cid]));
                    changed = true;
                }
                if local.track_cte_facts {
                    let def_id = child_id.unwrap_or_else(|| memo.intern(&child));
                    child_id = Some(def_id);
                    let _ = memo.properties_for_id(&child, def_id, def_scope);
                    local.scope = memo.extend_scope(outer_scope, cte.id, def_id, def_scope);
                } else {
                    local.scope = outer_scope;
                }
                if let Some(cid) = child_id {
                    new_cids.push(cid);
                } else {
                    all_ids = false;
                }
                let output_arc = child_id.map(|id| memo.schema_of(id));
                let output = match &output_arc {
                    Some(s) => std::borrow::Cow::Borrowed(s.as_ref()),
                    None => child.schema_ref(),
                };
                if output.len() < original.len() {
                    count_fields(output.len());
                    let retained = output
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect();
                    local
                        .projections
                        .insert(cte.id, required_indices(&original, &retained));
                }
                cte.plan = child;
            }
            let body_orig = child_ids
                .as_ref()
                .and_then(|ids| ids.get(num_ctes).copied());
            let (new_body, body_changed, body_id) =
                prune_with_id(body.take(), required, &local, body_orig, memo)?;
            changed |= body_changed;
            **body = new_body;
            if let Some(bid) = body_id {
                new_cids.push(bid);
            } else {
                all_ids = false;
            }
            let out_id = if !changed {
                orig_id
            } else if all_ids {
                Some(memo.intern_with_children(&plan, &new_cids))
            } else {
                None
            };
            Ok((plan, changed, out_id))
        }
        LogicalPlan::Union { inputs, schema } => {
            if let Some(keep) = narrow_union_indices(inputs, schema, required) {
                let mut branches = Vec::new();
                let mut new_cids = Vec::with_capacity(inputs.len());
                let mut all_ids = orig_id.is_some();
                for (idx, branch) in std::mem::take(inputs).into_iter().enumerate() {
                    let bid = child_ids.as_ref().and_then(|ids| ids.get(idx).copied());
                    let bschema = match bid {
                        Some(id) => (*memo.schema_of(id)).clone(),
                        None => branch.schema(),
                    };
                    let fields = bschema.project(&keep)?;
                    count_fields(2 * fields.len());
                    let projected = LogicalPlan::Project {
                        input: Box::new(branch),
                        exprs: fields.fields.iter().map(col_ref).collect(),
                        schema: fields.clone(),
                    };
                    let wanted = fields
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect();
                    let proj_id = bid.map(|id| memo.intern_with_children(&projected, &[id]));
                    let (pruned_b, _, out_bid) =
                        prune_with_id(projected, &wanted, uses, proj_id, memo)?;
                    if let Some(id) = out_bid {
                        new_cids.push(id);
                    } else {
                        all_ids = false;
                    }
                    branches.push(pruned_b);
                }
                *inputs = branches;
                *schema = schema.project(&keep)?;
                let out_id = if all_ids {
                    Some(memo.intern_with_children(&plan, &new_cids))
                } else {
                    None
                };
                return Ok((plan, true, out_id));
            }
            let (new_inputs, any_changed, new_cids) =
                prune_set_inputs(std::mem::take(inputs), uses, child_ids.as_deref(), memo)?;
            *inputs = new_inputs;
            let out_id = if !any_changed {
                orig_id
            } else {
                new_cids.map(|cids| memo.intern_with_children(&plan, &cids))
            };
            Ok((plan, any_changed, out_id))
        }
        _ => Ok((plan, false, orig_id)),
    }
}

type PrunedSetInputs = (Vec<LogicalPlan>, bool, Option<Vec<PlanId>>);

// Set inputs are combined by position. Each branch may have different field names.
#[stacksafe::stacksafe]
fn prune_set_inputs(
    inputs: Vec<LogicalPlan>,
    uses: &PruneState,
    child_ids: Option<&[PlanId]>,
    memo: &mut PlanMemo,
) -> Result<PrunedSetInputs, IrError> {
    let mut changed = false;
    let mut children = Vec::with_capacity(inputs.len());
    let mut new_cids = Vec::with_capacity(inputs.len());
    let mut all_ids = child_ids.is_some();
    for (idx, input) in inputs.into_iter().enumerate() {
        let bid = child_ids.and_then(|ids| ids.get(idx).copied());
        let required = match bid {
            Some(id) => memo
                .schema_of(id)
                .fields
                .iter()
                .map(Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
            None => input
                .schema_ref()
                .fields
                .iter()
                .map(Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
        };
        let (child, pruned, next_bid) = prune_with_id(input, &required, uses, bid, memo)?;
        changed |= pruned;
        if let Some(id) = next_bid {
            new_cids.push(id);
        } else {
            all_ids = false;
        }
        children.push(child);
    }
    Ok((children, changed, all_ids.then_some(new_cids)))
}
