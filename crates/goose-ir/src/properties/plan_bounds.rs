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

//! Certified numeric (integer and decimal) column bounds across logical plans,
//! memoized structurally by `(PlanId, ScopeId)` in [`PlanMemo`] and shared by
//! logical optimization and physical planning.

use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;

use crate::AggFunc;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::WindowExpr;
use crate::WindowFunc;
use crate::domain::ProvenDomain;
use crate::memo::CteEnv;
use crate::memo::PlanId;
use crate::memo::PlanMemo;
use crate::memo::ScopeId;
use crate::properties::NumericBound;
use crate::properties::SchemaSlotIndex;
use crate::properties::bounds::scalar_domain;
use crate::properties::checked_integer_bound;
use crate::properties::column_slot;
use crate::properties::equal_slots;
use crate::properties::expr_numeric_bound;
use crate::properties::sum_expr_bound;
use crate::split_conjunction_ref;

/// Read-only scoped view over a [`PlanMemo`] for immutable region walks.
pub struct BoundLookup<'a> {
    stats: Option<&'a dyn StatisticsProvider>,
    ctes: &'a HashMap<u64, &'a LogicalPlan>,
    memo: RefCell<PlanMemo>,
}

impl<'a> BoundLookup<'a> {
    pub fn new(
        stats: Option<&'a dyn StatisticsProvider>,
        ctes: &'a HashMap<u64, &'a LogicalPlan>,
    ) -> Self {
        Self {
            stats,
            ctes,
            memo: RefCell::new(PlanMemo::new()),
        }
    }

    pub fn column(&self, plan: &LogicalPlan, slot: usize) -> Option<NumericBound> {
        column_bounds(
            plan,
            slot,
            self.ctes,
            self.stats,
            &mut self.memo.borrow_mut(),
        )
    }

    #[cfg(feature = "test-utils")]
    pub fn cached_slot_count(&self) -> usize {
        self.memo.borrow().certified_bound_slot_count()
    }
}

fn collect_cte_refs(plan: &LogicalPlan, out: &mut Vec<u64>) {
    if let LogicalPlan::CteRef { id, .. } = plan {
        out.push(*id);
    }
    let Ok(()) = plan.try_for_each_child(|child| {
        collect_cte_refs(child, out);
        Ok::<_, std::convert::Infallible>(())
    });
}

/// Order flat CTE definitions so producers precede consumers (breaking ties by ascending CTE id).
fn order_definitions<'a>(
    definitions: &HashMap<u64, &'a LogicalPlan>,
) -> Vec<(u64, &'a LogicalPlan)> {
    let mut sorted: Vec<(u64, &'a LogicalPlan)> =
        definitions.iter().map(|(&id, &p)| (id, p)).collect();
    sorted.sort_unstable_by_key(|(id, _)| *id);
    if sorted.len() <= 1 {
        return sorted;
    }
    let mut visited = HashSet::with_capacity(sorted.len());
    let mut ordered = Vec::with_capacity(sorted.len());
    fn visit<'a>(
        id: u64,
        definitions: &HashMap<u64, &'a LogicalPlan>,
        visited: &mut HashSet<u64>,
        ordered: &mut Vec<(u64, &'a LogicalPlan)>,
    ) {
        if !visited.insert(id) {
            return;
        }
        let Some(&plan) = definitions.get(&id) else {
            return;
        };
        let mut refs = Vec::new();
        collect_cte_refs(plan, &mut refs);
        refs.sort_unstable();
        refs.dedup();
        for dep in refs {
            if dep != id && definitions.contains_key(&dep) {
                visit(dep, definitions, visited, ordered);
            }
        }
        ordered.push((id, plan));
    }
    for (id, _) in &sorted {
        visit(*id, definitions, &mut visited, &mut ordered);
    }
    ordered
}

fn with_definitions_scope<R>(
    definitions: &HashMap<u64, &LogicalPlan>,
    memo: &mut PlanMemo,
    f: impl FnOnce(ScopeId, &CteEnv<'_>, &mut PlanMemo) -> R,
) -> R {
    if definitions.is_empty() {
        return f(ScopeId::EMPTY, &CteEnv::empty(), memo);
    }
    let empty_env = CteEnv::empty();
    let ordered = order_definitions(definitions);
    let mut scope = ScopeId::EMPTY;
    let mut defs = Vec::with_capacity(ordered.len());
    for (cte_id, def_plan) in ordered {
        let def_id = memo.intern(def_plan);
        let def_scope = memo.mask_scope(scope, cte_id);
        defs.push((cte_id, def_id, def_scope, def_plan));
        scope = memo.extend_scope(scope, cte_id, def_id, def_scope);
    }
    let env = CteEnv::push_defs(&empty_env, defs);
    f(scope, &env, memo)
}

pub fn expr_bounds(
    expr: &Expr,
    input: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    with_definitions_scope(definitions, memo, |scope, env, memo| {
        expr_bounds_in_scope(expr, input, scope, env, stats, memo)
    })
}

pub fn expr_bounds_in_scope(
    expr: &Expr,
    input: &LogicalPlan,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    let input_id = memo.intern(input);
    expr_bounds_by_id(expr, input, input_id, scope, env, stats, memo)
}

/// Proves a non-overflowing numeric bound for `SUM(arg)` over `input` using certified
/// row-count upper bounds and optional per-row numeric bounds.
pub fn sum_bounds(
    arg: &Expr,
    output: &DataType,
    input: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    with_definitions_scope(definitions, memo, |scope, env, memo| {
        let input_id = memo.intern(input);
        sum_bounds_by_id((arg, output), (input, input_id), scope, env, stats, memo)
    })
}

fn sum_bounds_by_id(
    (arg, output): (&Expr, &DataType),
    (input, input_id): (&LogicalPlan, PlanId),
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    let max_rows = row_bound(input, input_id, scope, env, stats, memo)
        .and_then(|r| u64::try_from(r).ok())
        .unwrap_or(u64::MAX);
    let schema = memo.schema_of(input_id);
    let arg_ty = arg.data_type(&schema).ok()?;
    let arg_bound = expr_bounds_by_id(arg, input, input_id, scope, env, stats, memo);
    sum_expr_bound(arg_bound, &arg_ty, output, max_rows)
}

fn expr_bounds_by_id(
    expr: &Expr,
    input: &LogicalPlan,
    input_id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    let schema = memo.schema_of(input_id);
    let cell = RefCell::new(memo);
    expr_numeric_bound(expr, &schema, true, &|col_slot| {
        column_bounds_by_id(
            input,
            input_id,
            col_slot,
            scope,
            env,
            stats,
            &mut cell.borrow_mut(),
        )
    })
}

pub fn column_bounds(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    with_definitions_scope(definitions, memo, |scope, env, memo| {
        column_bounds_in_scope(plan, index, scope, env, stats, memo)
    })
}

pub fn column_bounds_in_scope(
    plan: &LogicalPlan,
    index: usize,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    let plan_id = memo.intern(plan);
    column_bounds_by_id(plan, plan_id, index, scope, env, stats, memo)
}

#[stacksafe::stacksafe]
fn column_bounds_by_id(
    plan: &LogicalPlan,
    plan_id: PlanId,
    index: usize,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    if let Some(cached) = memo.cached_bound(plan_id, scope, index) {
        return cached;
    }
    // Reserve the slot before recursing to guard against cyclic references.
    memo.set_bound(plan_id, scope, index, None);
    let cached_prop_bound = memo
        .cached_properties_ref(plan_id, scope)
        .and_then(|props| props.domain(index))
        .and_then(ProvenDomain::to_numeric_bound);
    let derived = exact_column_bound(plan, plan_id, index, scope, env, stats, memo);
    let result = intersect_bounds(derived, cached_prop_bound);
    memo.set_bound(plan_id, scope, index, result);
    result
}

fn intersect_bounds(a: Option<NumericBound>, b: Option<NumericBound>) -> Option<NumericBound> {
    match (a, b) {
        (Some(x), Some(y)) => x.intersect(y),
        (a, b) => a.or(b),
    }
}

fn join_source<'a>(
    kind: JoinType,
    left: &'a LogicalPlan,
    left_id: PlanId,
    left_len: usize,
    right: &'a LogicalPlan,
    right_id: PlanId,
    index: usize,
) -> Option<(&'a LogicalPlan, PlanId, usize)> {
    if kind == JoinType::RightSemi {
        return Some((right, right_id, index));
    }
    if index < left_len {
        Some((left, left_id, index))
    } else if matches!(
        kind,
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn
    ) {
        None
    } else {
        Some((right, right_id, index - left_len))
    }
}

#[stacksafe::stacksafe]
fn exact_column_bound(
    plan: &LogicalPlan,
    plan_id: PlanId,
    index: usize,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<NumericBound> {
    let child = |input: &LogicalPlan, child_id: PlanId, i: usize, memo: &mut PlanMemo| {
        column_bounds_by_id(input, child_id, i, scope, env, stats, memo)
    };
    match plan {
        LogicalPlan::Values { rows, schema } => {
            let ty = &schema.fields.get(index)?.data_type;
            if rows.is_empty() || !rows.iter().all(|row| index < row.len()) {
                return None;
            }
            scalar_domain(ty, rows.iter().map(|row| &row[index]))?.to_numeric_bound()
        }
        LogicalPlan::TableScan(spec) => {
            // Scan filters are advisory. Only the source can certify a bound.
            let stats = stats?;
            let i = if !spec.scan_fields.is_empty() {
                let sf = spec.scan_fields.get(index)?;
                if sf.projection != crate::ColumnProjection::Full {
                    return None;
                }
                sf.col
            } else {
                match &spec.projection {
                    Some(indices) => *indices.get(index)?,
                    None => index,
                }
            };
            let field = spec.schema.fields.get(i)?;
            if spec
                .schema
                .fields
                .iter()
                .enumerate()
                .any(|(j, f)| i != j && f.name == field.name)
            {
                return None;
            }
            let (lo, hi) = stats.integer_bounds(&spec.table_name, &field.name)?;
            checked_integer_bound(lo, hi, &field.data_type)
        }
        LogicalPlan::Filter { input, predicate } => {
            let input_id = memo.child_ids_of(plan_id)[0];
            let pred_bounds = memo.filter_pred_bounds(plan_id, predicate, input_id);
            let restriction = pred_bounds.domains.get(&index).copied();
            let peers: Vec<usize> = pred_bounds
                .equivalences
                .iter()
                .find(|class| class.contains(&index))
                .map(|class| class.iter().copied().filter(|&s| s != index).collect())
                .unwrap_or_default();
            let mut bound = intersect_bounds(child(input, input_id, index, memo), restriction);
            for peer in peers {
                bound = intersect_bounds(bound, child(input, input_id, peer, memo));
            }
            bound
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let input_id = memo.child_ids_of(plan_id)[0];
            let expr = exprs.get(index)?;
            let input_schema = memo.schema_of(input_id);
            if let Some(i) = column_slot(expr, &input_schema) {
                child(input, input_id, i, memo)
            } else {
                expr_bounds_by_id(expr, input, input_id, scope, env, stats, memo)
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty() => {
            let input_id = memo.child_ids_of(plan_id)[0];
            if let Some(expr) = group_exprs.get(index) {
                return expr_bounds_by_id(expr, input, input_id, scope, env, stats, memo);
            }
            let Expr::Aggregate { func, args, .. } = aggr_exprs.get(index - group_exprs.len())?
            else {
                return None;
            };
            match (func, args.as_slice()) {
                (AggFunc::Min | AggFunc::Max, [arg]) => {
                    expr_bounds_by_id(arg, input, input_id, scope, env, stats, memo)
                }
                (AggFunc::Count, _) => Some(NumericBound::Integer(
                    0,
                    row_bound(input, input_id, scope, env, stats, memo)?,
                )),
                _ => None,
            }
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            ..
        } => {
            let input_id = memo.child_ids_of(plan_id)[0];
            let inputs = memo.schema_of(input_id).len();
            if index < inputs {
                return child(input, input_id, index, memo);
            }
            let func = window_exprs.get(index - inputs)?.func;
            if func.is_rank() {
                let limit = partition_limit
                    .filter(|_| WindowExpr::prefix_function(window_exprs) == Some(func));
                let upper = limit
                    .map(|n| n as i128)
                    .or_else(|| row_bound(input, input_id, scope, env, stats, memo))?;
                Some(NumericBound::Integer(1, upper))
            } else if func == WindowFunc::Count {
                Some(NumericBound::Integer(
                    0,
                    row_bound(input, input_id, scope, env, stats, memo)?,
                ))
            } else {
                None
            }
        }
        LogicalPlan::Sort { input, .. } | LogicalPlan::Limit { input, .. } => {
            let input_id = memo.child_ids_of(plan_id)[0];
            child(input, input_id, index, memo)
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let join_type = kind.non_asof_join_type()?;
            let child_ids = memo.child_ids_of(plan_id);
            let (left_id, right_id) = (child_ids[0], child_ids[1]);
            let left_schema = memo.schema_of(left_id);
            let (input, input_id, i) = join_source(
                join_type,
                left,
                left_id,
                left_schema.len(),
                right,
                right_id,
                index,
            )?;
            let mut bound = child(input, input_id, i, memo);
            if join_type == JoinType::LeftSemi
                && let Some(expr) = condition
            {
                let right_schema = memo.schema_of(right_id);
                for term in split_conjunction_ref(expr) {
                    if let Expr::BinaryExpr {
                        left: l,
                        op: BinaryOp::IsNotDistinctFrom,
                        right: r,
                        ..
                    } = term
                        && let Some((l_idx, r_idx)) = equal_slots(l, r, &left_schema, &right_schema)
                            .or_else(|| equal_slots(r, l, &left_schema, &right_schema))
                        && l_idx == i
                    {
                        bound = intersect_bounds(bound, child(right, right_id, r_idx, memo));
                    }
                }
            }
            bound
        }
        LogicalPlan::Union { inputs, .. } => {
            let child_ids = memo.child_ids_of(plan_id).to_vec();
            let mut iter = inputs.iter().zip(child_ids);
            let (first_plan, first_id) = iter.next()?;
            let first = child(first_plan, first_id, index, memo)?;
            iter.try_fold(first, |acc, (branch, branch_id)| {
                acc.union(child(branch, branch_id, index, memo)?)
            })
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let child_ids = memo.child_ids_of(plan_id).to_vec();
            let mut cur_scope = scope;
            let mut defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                Vec::with_capacity(ctes.len());
            for (def, &def_id) in ctes.iter().zip(&child_ids) {
                if defs.iter().any(|(id, ..)| *id == def.id) {
                    return None;
                }
                let def_scope = memo.mask_scope(cur_scope, def.id);
                defs.push((def.id, def_id, def_scope, &def.plan));
                cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
            }
            let body_id = *child_ids.last()?;
            let scoped_env = CteEnv::push_defs(env, defs);
            column_bounds_by_id(body, body_id, index, cur_scope, &scoped_env, stats, memo)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let (def_id, def_scope) = memo.resolve_cte(scope, *cte_id)?;
            let (def_plan, def_env) = env.resolve(def_id, def_scope)?;
            let source = memo.cte_replay_slot(plan_id, def_id, schema, index)?;
            column_bounds_by_id(def_plan, def_id, source, def_scope, def_env, stats, memo)
        }
        _ => None,
    }
}

/// Returns `true` when `expr` is an integer equality `left_expr = right_expr` spanning `left`
/// and `right` whose non-bare arithmetic operands have statically certified integer bounds
/// under `lookup`, allowing safe hash-key extraction without speculative overflow.
pub fn is_bounded_int_equality(
    expr: &Expr,
    left: &LogicalPlan,
    ls: &Schema,
    right: &LogicalPlan,
    rs: &Schema,
    lookup: &BoundLookup<'_>,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = expr
    else {
        return false;
    };
    if a.get_type() != b.get_type() || !a.get_type().is_integer() {
        return false;
    }
    let left_index = SchemaSlotIndex::new(ls);
    let right_index = SchemaSlotIndex::new(rs);
    let side_of = |e: &Expr| -> Option<bool> {
        let mut saw_l = false;
        let mut saw_r = false;
        let mut bad = false;
        e.any_expr(&mut |node| {
            if matches!(node, Expr::Column { .. }) {
                match (
                    left_index.unique_slot(node).is_some(),
                    right_index.unique_slot(node).is_some(),
                ) {
                    (true, false) => saw_l = true,
                    (false, true) => saw_r = true,
                    _ => bad = true,
                }
            }
            bad
        });
        if bad || saw_l == saw_r {
            None
        } else {
            Some(saw_l)
        }
    };
    let Some((left_expr, right_expr)) = (match (side_of(a), side_of(b)) {
        (Some(true), Some(false)) => Some((a.as_ref(), b.as_ref())),
        (Some(false), Some(true)) => Some((b.as_ref(), a.as_ref())),
        _ => None,
    }) else {
        return false;
    };
    [(left_expr, left, ls), (right_expr, right, rs)]
        .into_iter()
        .all(|(e, plan, schema)| {
            matches!(e, Expr::Column { .. })
                || matches!(
                    expr_numeric_bound(e, schema, false, &|slot| lookup.column(plan, slot)),
                    Some(NumericBound::Integer(..))
                )
        })
}

fn row_bound(
    mut input: &LogicalPlan,
    mut input_id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    stats: Option<&dyn StatisticsProvider>,
    memo: &mut PlanMemo,
) -> Option<i128> {
    loop {
        let rows = memo
            .cached_row_estimate(input_id, scope)
            .unwrap_or_else(|| {
                let cte_plans = memo.cte_plan_map(scope, env);
                memo.row_estimate_with_ctes(input, scope, stats, &cte_plans)
            });
        if let Some(limit) = rows.output.upper_bound() {
            return (0.0..(1_u64 << 53) as f64)
                .contains(&limit)
                .then_some(limit.ceil() as i128);
        }
        match input {
            LogicalPlan::Filter { input: child, .. }
            | LogicalPlan::Project { input: child, .. }
            | LogicalPlan::Sort { input: child, .. } => {
                input_id = memo.child_ids_of(input_id)[0];
                input = child;
            }
            _ => return None,
        }
    }
}
