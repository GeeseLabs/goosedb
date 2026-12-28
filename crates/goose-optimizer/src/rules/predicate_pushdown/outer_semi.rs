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

//! Derive a left-side `LeftSemi` union filter from a null-rejecting disjunction over a chain
//! of same-left-spine `LEFT JOIN`s.
//!
//! Given `Filter(p)` over `L LEFT JOIN R_1 ON L.k = R_1.k ... LEFT JOIN R_m ON L.k = R_m.k`:
//! if `p` references columns from `S ⊆ {1..m}` (`|S| >= 2`) and evaluates to `FALSE` or `NULL`
//! whenever every column from every `R_j` (`j ∈ S`) is `NULL`, then any surviving row of `L`
//! must match at least one `R_j` (`j ∈ S`) on the common `BinaryOp::Eq` keys `k`.
//!
//! Placing `L LEFT SEMI JOIN (UNION ALL π_k(R_j))` on `L` (or below `L`'s grouping `Aggregate`
//! when `k` are grouping keys) preserves exact semantics — including `NULL` join keys — while
//! keeping `Filter(p)` intact above the outer join chain. Each referenced non-`CteRef` `R_j` is
//! bound once in a `WithCtes` so `R_j` is never scanned or aggregated twice.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::expr_is_infallible;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::is_substitutable_eq_type;

use crate::algebra::CteBlockAnalysis;
use crate::algebra::join_exprs_safe_with_output;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::constant_folding::fold_expr;
use crate::support::bindings::expr_has_subquery_or_outer;
use crate::support::bindings::map_columns;
use crate::support::bindings::slot;
use crate::support::bindings::split_join_condition_infallible;
use crate::support::outer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotOwner {
    BaseLeft(usize),
    Right(usize, usize),
}

struct ChainInfo {
    /// Per top-schema slot ownership, resolving through column-passthrough projections.
    top_owners: Vec<SlotOwner>,
    /// For each left-join depth `0..m` (outermost = 0), map `base_left_slot -> (right_slot, dt)`.
    join_equi_keys: Vec<BTreeMap<usize, (usize, DataType)>>,
    /// Number of fields in `base_left`.
    base_left_len: usize,
}

fn peel_column_project_slots(exprs: &[Expr], child_schema: &Schema) -> Option<Vec<usize>> {
    exprs
        .iter()
        .map(|e| {
            matches!(e, Expr::Column { .. })
                .then(|| slot(e, child_schema))
                .flatten()
        })
        .collect()
}

fn analyze_left_join_chain(root: &LogicalPlan) -> Option<ChainInfo> {
    // Walk down the left spine, recording each `Left` join and intermediate column-passthrough
    // `Project` mappings, then resolve slot ownership bottom-up.
    enum Step<'a> {
        Project(Vec<usize>),
        LeftJoin {
            join_idx: usize,
            left_len: usize,
            right_len: usize,
            left_schema: Schema,
            right_schema: Schema,
            condition: &'a Expr,
        },
    }

    let mut steps: Vec<Step<'_>> = Vec::new();
    let mut pending_projects: Vec<Vec<usize>> = Vec::new();
    let mut join_count = 0usize;
    let mut base_left = root;
    let mut cur = root;

    loop {
        match cur {
            LogicalPlan::Join {
                left,
                right,
                kind: JoinKind::Regular(JoinType::Left),
                condition: Some(cond),
                schema,
            } => {
                let ls = left.schema();
                let rs = right.schema();
                if schema.len() != ls.len() + rs.len()
                    || !join_exprs_safe_with_output(&ls, &rs, None, Some(cond))
                {
                    break;
                }
                for slots in pending_projects.drain(..) {
                    steps.push(Step::Project(slots));
                }
                let join_idx = join_count;
                join_count += 1;
                steps.push(Step::LeftJoin {
                    join_idx,
                    left_len: ls.len(),
                    right_len: rs.len(),
                    left_schema: ls,
                    right_schema: rs,
                    condition: cond,
                });
                base_left = left;
                cur = left;
            }
            LogicalPlan::Project { input, exprs, .. } if join_count > 0 => {
                let child_schema = input.schema();
                let Some(slots) = peel_column_project_slots(exprs, &child_schema) else {
                    break;
                };
                pending_projects.push(slots);
                cur = input;
            }
            _ => break,
        }
    }

    if join_count < 2 {
        return None;
    }

    let base_left_len = base_left.schema_ref().len();
    let mut owners: Vec<SlotOwner> = (0..base_left_len).map(SlotOwner::BaseLeft).collect();
    let mut join_equi_keys: Vec<BTreeMap<usize, (usize, DataType)>> =
        vec![BTreeMap::new(); join_count];

    for step in steps.into_iter().rev() {
        match step {
            Step::Project(slots) => {
                owners = slots.into_iter().map(|s| owners[s]).collect();
            }
            Step::LeftJoin {
                join_idx,
                left_len,
                right_len,
                left_schema,
                right_schema,
                condition,
            } => {
                debug_assert_eq!(owners.len(), left_len);
                let (on, _) =
                    split_join_condition_infallible(Some(condition), &left_schema, &right_schema);
                let mut key_map = BTreeMap::new();
                for (l_expr, r_expr) in on {
                    if !matches!(l_expr, Expr::Column { .. })
                        || !matches!(r_expr, Expr::Column { .. })
                    {
                        continue;
                    }
                    let (Some(ls), Some(rs)) =
                        (slot(&l_expr, &left_schema), slot(&r_expr, &right_schema))
                    else {
                        continue;
                    };
                    let SlotOwner::BaseLeft(base_slot) = owners[ls] else {
                        continue;
                    };
                    let l_dt = &left_schema.field(ls).data_type;
                    let r_dt = &right_schema.field(rs).data_type;
                    if l_dt == r_dt && is_substitutable_eq_type(l_dt) {
                        key_map.entry(base_slot).or_insert((rs, l_dt.clone()));
                    }
                }
                join_equi_keys[join_idx] = key_map;
                for r_slot in 0..right_len {
                    owners.push(SlotOwner::Right(join_idx, r_slot));
                }
            }
        }
    }

    Some(ChainInfo {
        top_owners: owners,
        join_equi_keys,
        base_left_len,
    })
}

fn rejects_all_rights_null(
    conjunct: &Expr,
    top_schema: &Schema,
    top_owners: &[SlotOwner],
) -> Option<BTreeSet<usize>> {
    if !conjunct.is_deterministic_scalar()
        || expr_has_subquery_or_outer(conjunct)
        || !expr_is_infallible(conjunct, Some(top_schema))
    {
        return None;
    }
    let mut referenced_rights = BTreeSet::new();
    let mut unresolved = false;
    conjunct.any_expr(&mut |e| {
        if matches!(e, Expr::Column { .. }) {
            let Some(s) = slot(e, top_schema) else {
                unresolved = true;
                return true;
            };
            if let SlotOwner::Right(j, _) = top_owners[s] {
                referenced_rights.insert(j);
            }
        }
        false
    });
    if unresolved || referenced_rights.len() < 2 {
        return None;
    }

    let substituted = map_columns(conjunct, |col| {
        let s = slot(col, top_schema)?;
        match top_owners[s] {
            SlotOwner::Right(j, _) if referenced_rights.contains(&j) => Some(Expr::Literal(
                ScalarValue::Null(top_schema.field(s).data_type.clone()),
            )),
            _ => Some(col.clone()),
        }
    })?;

    let folded = fold_expr(substituted, top_schema).ok()?.data;
    outer::rejects(&folded, &|_| false).then_some(referenced_rights)
}

#[stacksafe::stacksafe]
fn plan_is_shareable_deterministic(
    plan: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    visited_ctes: &mut HashSet<u64>,
) -> bool {
    let expr_ok = |e: &Expr| e.is_deterministic_scalar() && !expr_has_subquery_or_outer(e);
    let node_ok = match plan {
        LogicalPlan::TableScan(spec) => spec.filters.iter().all(expr_ok),
        LogicalPlan::Filter { predicate, .. } => expr_ok(predicate),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(expr_ok),
        LogicalPlan::Join { condition, .. } => condition.as_ref().is_none_or(expr_ok),
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().all(expr_ok)
                && aggr_exprs.iter().all(|a| match a {
                    Expr::Aggregate {
                        args,
                        filter,
                        order_by,
                        ..
                    } => {
                        args.iter().all(expr_ok)
                            && filter.as_deref().is_none_or(expr_ok)
                            && order_by.iter().all(|s| expr_ok(&s.expr))
                    }
                    _ => false,
                })
        }
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| expr_ok(&s.expr)),
        LogicalPlan::CteRef { id, .. } => {
            if !visited_ctes.insert(*id) {
                true
            } else if let Some(def) = definitions.get(id) {
                plan_is_shareable_deterministic(def, definitions, visited_ctes)
            } else {
                true
            }
        }
        LogicalPlan::Limit { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Values { .. }
        | LogicalPlan::WithCtes { .. } => true,
        _ => false,
    };
    node_ok
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_shareable_deterministic(child, definitions, visited_ctes))
}

#[stacksafe::stacksafe]
fn max_ordinary_cte_id_in_plan(plan: &LogicalPlan, acc: &mut u64) {
    let record = |id: u64, acc: &mut u64| {
        if id < goose_ir::recursion::RECURSIVE_CTE_ID_BASE {
            *acc = (*acc).max(id);
        }
    };
    match plan {
        LogicalPlan::WithCtes { ctes, .. } => {
            for cte in ctes {
                record(cte.id, acc);
            }
        }
        LogicalPlan::CteRef { id, .. } => record(*id, acc),
        _ => {}
    }
    for child in plan.children() {
        max_ordinary_cte_id_in_plan(child, acc);
    }
}

/// Walk `Filter` / column-passthrough `Project` / `WithCtes` at the top of `target` to see if
/// an equivalent `LeftSemi` join on `target_slots` is already present (ensuring idempotency).
fn already_has_semi_filter(mut target: &LogicalPlan, target_slots: &[usize]) -> bool {
    let mut tracked: Vec<usize> = target_slots.to_vec();
    loop {
        match target {
            LogicalPlan::Filter { input, .. } | LogicalPlan::WithCtes { body: input, .. } => {
                target = input;
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let child_schema = input.schema();
                let Some(slots) = peel_column_project_slots(exprs, &child_schema) else {
                    return false;
                };
                tracked = tracked.into_iter().map(|s| slots[s]).collect();
                target = input;
            }
            LogicalPlan::Join {
                left,
                right,
                kind: JoinKind::Regular(JoinType::LeftSemi),
                condition: Some(cond),
                ..
            } => {
                let ls = left.schema();
                let rs = right.schema();
                let (on, _) = split_join_condition_infallible(Some(cond), &ls, &rs);
                let semi_left_slots: HashSet<usize> =
                    on.iter().filter_map(|(l, _)| slot(l, &ls)).collect();
                if tracked.iter().all(|s| semi_left_slots.contains(s)) {
                    return true;
                }
                target = left;
            }
            _ => return false,
        }
    }
}

/// Check if `base_left` is `Project* -> Aggregate(group_exprs, aggr_exprs)` where every
/// `common_base_slots` maps directly to a bare input column of the `Aggregate` and all
/// aggregate inputs are infallible. Returns the mapped `agg_input` slots if pushable below
/// the `Aggregate`.
fn aggregate_pushdown_slots(
    base_left: &LogicalPlan,
    common_base_slots: &[usize],
) -> Option<Vec<usize>> {
    let mut mapped = common_base_slots.to_vec();
    let mut cur = base_left;
    while let LogicalPlan::Project { input, exprs, .. } = cur {
        let child_schema = input.schema();
        let slots = peel_column_project_slots(exprs, &child_schema)?;
        mapped = mapped.into_iter().map(|s| slots[s]).collect();
        cur = input;
    }
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        ..
    } = cur
    else {
        return None;
    };
    if !default_groups.is_empty() || !grouping_sets.is_empty() || group_exprs.is_empty() {
        return None;
    }
    let agg_in_schema = input.schema();
    if !group_exprs
        .iter()
        .all(|e| e.is_deterministic_scalar() && expr_is_infallible(e, Some(&agg_in_schema)))
    {
        return None;
    }
    let aggr_args_infallible = aggr_exprs.iter().all(|e| match e {
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|s| &s.expr))
            .all(|a| a.is_deterministic_scalar() && expr_is_infallible(a, Some(&agg_in_schema))),
        _ => false,
    });
    if !aggr_args_infallible {
        return None;
    }
    let mut agg_in_slots = Vec::with_capacity(mapped.len());
    for g_idx in mapped {
        let g_expr = group_exprs.get(g_idx)?;
        if !matches!(g_expr, Expr::Column { .. }) {
            return None;
        }
        let in_slot = slot(g_expr, &agg_in_schema)?;
        agg_in_slots.push(in_slot);
    }
    Some(agg_in_slots)
}

fn walk_to_base_left_ref(mut cur: &LogicalPlan, join_count: usize) -> &LogicalPlan {
    let mut remaining = join_count;
    while remaining > 0 {
        match cur {
            LogicalPlan::Join { left, .. } => {
                remaining -= 1;
                cur = left;
            }
            LogicalPlan::Project { input, .. } => cur = input,
            _ => unreachable!("chain length already verified"),
        }
    }
    cur
}

fn walk_to_base_left_mut(mut cur: &mut LogicalPlan, join_count: usize) -> &mut LogicalPlan {
    let mut remaining = join_count;
    while remaining > 0 {
        match cur {
            LogicalPlan::Join { left, .. } => {
                remaining -= 1;
                cur = left;
            }
            LogicalPlan::Project { input, .. } => cur = input,
            _ => unreachable!("chain length already verified"),
        }
    }
    cur
}

fn wrap_target_with_semi(
    target: &mut LogicalPlan,
    target_slots: &[usize],
    union_plan: LogicalPlan,
) {
    let target_schema = target.schema();
    let union_schema = union_plan.schema();
    let eq_pairs: Vec<(Expr, Expr)> = target_slots
        .iter()
        .enumerate()
        .map(|(i, &t_slot)| {
            (
                col_ref(target_schema.field(t_slot)),
                col_ref(union_schema.field(i)),
            )
        })
        .collect();
    let prev = target.take();
    *target = LogicalPlan::Join {
        left: Box::new(prev),
        right: Box::new(union_plan),
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: join_condition(eq_pairs, None),
        schema: target_schema,
    };
}

/// Try to derive a left-side `LeftSemi` union filter from `keep_above` over a chain of
/// `LEFT JOIN`s rooted at `input`. Mutates `input` in place and returns `Some(new_ctes)`
/// (possibly empty if all referenced right sides were already `CteRef`s) when applied.
pub(super) fn try_derive_outer_disjunctive_semi(
    input: &mut LogicalPlan,
    keep_above: &[Expr],
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut CteBlockAnalysis,
    scope: &mut HashMap<u64, LogicalProperties>,
) -> Option<Vec<CteDef>> {
    let top_schema = input.schema();
    let chain = analyze_left_join_chain(input)?;
    let join_count = chain.join_equi_keys.len();
    debug_assert_eq!(chain.top_owners.len(), top_schema.len());

    // Find the first null-rejecting disjunction across >= 2 right sides that shares common
    // left-spine equi-join keys.
    let mut chosen: Option<(BTreeSet<usize>, Vec<usize>, Vec<DataType>)> = None;
    for c in keep_above {
        let Some(ref_rights) = rejects_all_rights_null(c, &top_schema, &chain.top_owners) else {
            continue;
        };
        if ref_rights
            .iter()
            .any(|&j| chain.join_equi_keys[j].is_empty())
        {
            continue;
        }
        let first_j = *ref_rights.iter().next().unwrap();
        let mut common_slots = Vec::new();
        let mut common_dts = Vec::new();
        for (&base_slot, (_, dt)) in &chain.join_equi_keys[first_j] {
            if base_slot < chain.base_left_len
                && ref_rights
                    .iter()
                    .all(|&j| chain.join_equi_keys[j].get(&base_slot).map(|(_, d)| d) == Some(dt))
            {
                common_slots.push(base_slot);
                common_dts.push(dt.clone());
            }
        }
        if !common_slots.is_empty() {
            chosen = Some((ref_rights, common_slots, common_dts));
            break;
        }
    }
    let (ref_rights, common_base_slots, common_dts) = chosen?;

    // Inspect target (`base_left` or its inner `Aggregate.input`) and check idempotency.
    let base_left_ref = walk_to_base_left_ref(input, join_count);
    debug_assert_eq!(base_left_ref.schema_ref().len(), chain.base_left_len);
    let agg_push = aggregate_pushdown_slots(base_left_ref, &common_base_slots);
    let (target_ref, target_slots): (&LogicalPlan, Vec<usize>) =
        if let Some(agg_slots) = agg_push.as_ref() {
            let mut cur = base_left_ref;
            while let LogicalPlan::Project { input: inner, .. } = cur {
                cur = inner;
            }
            let LogicalPlan::Aggregate { input: agg_in, .. } = cur else {
                unreachable!()
            };
            (agg_in.as_ref(), agg_slots.clone())
        } else {
            (base_left_ref, common_base_slots.clone())
        };

    // Require bound unique ColumnIds on target key slots and idempotency.
    let target_schema = target_ref.schema_ref();
    let mut seen_target_ids = HashSet::new();
    for &t_slot in &target_slots {
        let id = target_schema.field(t_slot).column_id();
        if !id.is_bound() || !seen_target_ids.insert(id) {
            return None;
        }
    }
    if !plan_is_infallible_subquery_mut(target_ref, scope) {
        return None;
    }
    if already_has_semi_filter(target_ref, &target_slots) {
        return None;
    }

    // Verify every referenced right side is deterministic and safe to share via WithCtes.
    {
        let mut cur = &*input;
        let mut idx = 0usize;
        let mut visited_ctes = HashSet::new();
        while idx < join_count {
            match cur {
                LogicalPlan::Join { left, right, .. } => {
                    if ref_rights.contains(&idx)
                        && !plan_is_shareable_deterministic(right, definitions, &mut visited_ctes)
                    {
                        return None;
                    }
                    idx += 1;
                    cur = left;
                }
                LogicalPlan::Project { input: inner, .. } => cur = inner,
                _ => unreachable!(),
            }
        }
    }

    analysis.forget_subtree(input);

    // Advance the process-global CTE allocator past any hand-constructed ordinary CTE IDs in
    // enclosing definitions or this subtree so sibling branches never collide in CteResults
    // or InlineCte.
    let mut max_seen = definitions
        .keys()
        .copied()
        .filter(|&id| id < goose_ir::recursion::RECURSIVE_CTE_ID_BASE)
        .max()
        .unwrap_or(0);
    max_ordinary_cte_id_in_plan(input, &mut max_seen);
    goose_ir::advance_cte_id_past(max_seen);

    let mut new_ctes: Vec<CteDef> = Vec::new();
    let mut union_arms: Vec<LogicalPlan> = Vec::with_capacity(ref_rights.len());
    let mut union_nullable = vec![false; common_base_slots.len()];

    // Hoist each referenced non-CteRef right side into `new_ctes` and build its key-only arm.
    {
        let mut cur = &mut *input;
        let mut idx = 0usize;
        while idx < join_count {
            match cur {
                LogicalPlan::Join { left, right, .. } => {
                    if ref_rights.contains(&idx) {
                        let r_orig_schema = right.schema();
                        let cte_id = match right.as_ref() {
                            LogicalPlan::CteRef { id, .. } => *id,
                            _ => {
                                let id = goose_ir::next_cte_id();
                                let r_plan = right.take();
                                new_ctes.push(CteDef {
                                    materialized: false,
                                    id,
                                    plan: r_plan,
                                });
                                **right = LogicalPlan::CteRef {
                                    id,
                                    schema: r_orig_schema.clone(),
                                };
                                id
                            }
                        };
                        let fresh_ref_fields: Vec<Field> = r_orig_schema
                            .fields
                            .iter()
                            .map(|f| f.clone().with_id(next_column_id()))
                            .collect();
                        let fresh_ref_schema = Schema::new(fresh_ref_fields);
                        let ref_plan = LogicalPlan::CteRef {
                            id: cte_id,
                            schema: fresh_ref_schema.clone(),
                        };
                        let mut proj_exprs = Vec::with_capacity(common_base_slots.len());
                        let mut proj_fields = Vec::with_capacity(common_base_slots.len());
                        for (k_i, &base_slot) in common_base_slots.iter().enumerate() {
                            let (r_slot, _) = chain.join_equi_keys[idx][&base_slot];
                            let src_field = fresh_ref_schema.field(r_slot);
                            union_nullable[k_i] |= src_field.nullable;
                            proj_exprs.push(col_ref(src_field));
                            proj_fields.push(
                                Field::new(
                                    format!("__outer_semi_k{k_i}"),
                                    common_dts[k_i].clone(),
                                    src_field.nullable,
                                )
                                .with_id(next_column_id()),
                            );
                        }
                        union_arms.push(LogicalPlan::Project {
                            input: Box::new(ref_plan),
                            exprs: proj_exprs,
                            schema: Schema::new(proj_fields),
                        });
                    }
                    idx += 1;
                    cur = left;
                }
                LogicalPlan::Project { input: inner, .. } => cur = inner,
                _ => unreachable!(),
            }
        }
    }

    let union_fields: Vec<Field> = common_dts
        .iter()
        .enumerate()
        .map(|(k_i, dt)| {
            Field::new(
                format!("__outer_semi_k{k_i}"),
                dt.clone(),
                union_nullable[k_i],
            )
            .with_id(next_column_id())
        })
        .collect();
    let union_plan = LogicalPlan::Union {
        inputs: union_arms,
        schema: Schema::new(union_fields),
    };

    // Place the LeftSemi on `agg_input` (if pushed below Aggregate) or `base_left`.
    let base_left_mut = walk_to_base_left_mut(input, join_count);
    if agg_push.is_some() {
        let mut cur = base_left_mut;
        while let LogicalPlan::Project { input: inner, .. } = cur {
            cur = inner;
        }
        let LogicalPlan::Aggregate { input: agg_in, .. } = cur else {
            unreachable!()
        };
        wrap_target_with_semi(agg_in.as_mut(), &target_slots, union_plan);
    } else {
        wrap_target_with_semi(base_left_mut, &target_slots, union_plan);
    }

    Some(new_ctes)
}
