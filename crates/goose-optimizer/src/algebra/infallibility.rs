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
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::cte_replay_slots;

use super::bounds::BoundsCache;
use crate::FACT_INFALLIBLE;
use crate::FACT_STRUCT_INFALLIBLE;

#[cfg(feature = "test-utils")]
std::thread_local! {
    pub static TEST_CROSS_INVALIDATE_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static TEST_SAFETY_FALLBACK_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// ---------------------------------------------------------------------------
// 2. Plan infallibility, properties, and CTE-blocking analysis
// ---------------------------------------------------------------------------

pub type Scope = HashMap<u64, LogicalProperties>;

/// Only infallible CTE producers are present. A consumer must also replay safely.
pub(crate) type SafeCtes = HashMap<u64, Arc<Schema>>;

pub(crate) fn restore_scope<V>(map: &mut HashMap<u64, V>, undo: Vec<(u64, Option<V>)>) {
    for (id, prev) in undo.into_iter().rev() {
        match prev {
            Some(v) => {
                map.insert(id, v);
            }
            None => {
                map.remove(&id);
            }
        }
    }
}

pub(crate) fn safe_replay(producer: &Schema, consumer: &Schema) -> bool {
    producer == consumer
        || cte_replay_slots(producer, consumer)
            .iter()
            .all(Option::is_some)
}

pub(crate) fn join_exprs_safe_with_output(
    left: &Schema,
    right: &Schema,
    output_schema: Option<&Schema>,
    condition: Option<&Expr>,
) -> bool {
    let Some(cond) = condition else {
        return true;
    };
    if crate::support::bindings::is_simple_bound_equi_join_safe(cond, left, right, false) {
        return true;
    }
    let matches_output = output_schema.is_some_and(|s| {
        s.len() == left.len() + right.len()
            && s.fields[..left.len()] == left.fields
            && s.fields[left.len()..] == right.fields
    });
    let owned_merged;
    let merged: &Schema = if matches_output {
        output_schema.expect("checked above")
    } else {
        owned_merged = left.merge(right);
        &owned_merged
    };
    if !expr_is_infallible(cond, Some(merged)) {
        return false;
    }
    let (on, _) = goose_ir::split_join_condition_with(Some(cond), left, right, |_| true);
    on.iter()
        .all(|(a, b)| match (a.data_type(left), b.data_type(right)) {
            (Ok(ta), Ok(tb)) => {
                ta == tb
                    || (ta.is_numeric() && tb.is_numeric())
                    || ta == goose_ir::DataType::Null
                    || tb == goose_ir::DataType::Null
            }
            _ => false,
        })
}

pub(crate) fn join_exprs_safe(left: &Schema, right: &Schema, condition: Option<&Expr>) -> bool {
    join_exprs_safe_with_output(left, right, None, condition)
}

fn child_schema_ref<'a>(
    child_schemas: Option<&'a [&'a Schema]>,
    idx: usize,
    child: &'a LogicalPlan,
) -> std::borrow::Cow<'a, Schema> {
    if let Some(s) = child_schemas.and_then(|arr| arr.get(idx).copied()) {
        std::borrow::Cow::Borrowed(s)
    } else {
        child.schema_ref()
    }
}

/// Whether `expr` is a mathematically non-overflowing multiplication of a narrow-precision
/// `SUM(Decimal(p, s))` output column by a small decimal literal (e.g. `0.5 * SUM(l_quantity)`).
fn is_bounded_decimal_sum_scale(expr: &Expr, input: &LogicalPlan) -> bool {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Mul,
        right,
        data_type: DataType::Decimal(38, out_s),
    } = expr
    else {
        return false;
    };
    let LogicalPlan::Aggregate {
        aggr_exprs,
        group_exprs,
        grouping_sets,
        schema: agg_schema,
        ..
    } = input
    else {
        return false;
    };
    let extract_small_dec = |e: &Expr| -> Option<(u16, i8)> {
        let (inner, cast_scale) = match e {
            Expr::Cast {
                expr,
                data_type: DataType::Decimal(_, cast_s),
            } => (expr.as_ref(), Some(*cast_s)),
            other => (other, None),
        };
        let Expr::Literal(ScalarValue::Decimal128(v, _, ls)) = inner else {
            return None;
        };
        let mag = v.unsigned_abs();
        let base_digits = if mag == 0 {
            0
        } else {
            (mag.ilog10() + 1) as u16
        };
        let scale_growth = cast_scale
            .map(|cs| u16::try_from((i16::from(cs) - i16::from(*ls)).max(0)).unwrap_or(u16::MAX))
            .unwrap_or(0);
        let eff_scale = cast_scale.map_or(*ls, |cs| (*ls).max(cs));
        Some((base_digits.saturating_add(scale_growth), eff_scale))
    };
    let ((lit_digits, lit_scale), col_expr) = if let Some(dec) = extract_small_dec(left) {
        (dec, right.as_ref())
    } else if let Some(dec) = extract_small_dec(right) {
        (dec, left.as_ref())
    } else {
        return false;
    };
    let Expr::Column { id: col_id, .. } = col_expr else {
        return false;
    };
    let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
    agg_schema
        .fields
        .iter()
        .skip(key_count)
        .zip(aggr_exprs.iter())
        .any(|(field, agg)| {
            field.column_id() == *col_id
                && matches!(
                    agg,
                    Expr::Aggregate {
                        func: AggFunc::Sum,
                        args,
                        ..
                    } if matches!(
                        args.first().map(Expr::get_type),
                        Some(DataType::Decimal(p, in_s))
                            if u16::from(p) + 20 + lit_digits <= 38
                                && i16::from(*out_s) <= i16::from(in_s) + i16::from(lit_scale)
                    )
                )
        })
}

/// Semantic infallibility check that folds pure literal subexpressions (such as
/// `CAST('2000-04-26' AS DATE)` or `DATE '1994-01-01' + INTERVAL '1' YEAR`) when
/// `SubqueryDecorrelation` runs before `ConstantFolding`. Unfoldable/failing
/// literals (e.g. `CAST('invalid-date' AS DATE)`) stay in place and remain fallible.
pub(crate) fn expr_is_infallible_folded(
    expr: &Expr,
    schema: &Schema,
    outer_in_scope: bool,
) -> bool {
    if expr.is_infallible_with(
        Some(schema),
        outer_in_scope,
        &goose_function::scalar_is_total,
        None,
    ) {
        return true;
    }
    crate::rules::constant_folding::fold_expr(expr.clone(), schema).is_ok_and(|folded| {
        folded.transformed
            && folded.data.is_infallible_with(
                Some(schema),
                outer_in_scope,
                &goose_function::scalar_is_total,
                None,
            )
    })
}

/// Conservative structural infallibility used on blocked outer-join paths (`!allow_inverse` /
/// `!allow_registry`) where exposing new filters through registry-total scalar functions (such as
/// `TRIM`) would allow `EquivalencePropagation` to suppress evaluation errors on a fallible outer
/// join target.
pub(crate) fn expr_is_structurally_infallible(expr: &Expr) -> bool {
    expr.is_infallible_with(
        None,
        true,
        &|f| matches!(f, ScalarFunc::ExtractEpoch | ScalarFunc::TryStrptime),
        None,
    )
}

fn node_infallible_inner(
    plan: &LogicalPlan,
    structural: bool,
    outer_in_scope: bool,
    child_schemas: Option<&[&Schema]>,
    cte_ok: impl Fn(u64, &Schema) -> bool,
) -> bool {
    let expr_ok = |e: &Expr, schema: &Schema| {
        if structural {
            expr_is_structurally_infallible(e)
        } else if outer_in_scope {
            expr_is_infallible_folded(e, schema, true)
        } else {
            e.is_infallible_with(Some(schema), false, &goose_function::scalar_is_total, None)
        }
    };
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(|e| expr_ok(e, &s.schema)),
        LogicalPlan::Values { .. } | LogicalPlan::Limit { .. } => true,
        LogicalPlan::WithCtes { .. } => structural,
        LogicalPlan::Union { .. } => !structural,
        LogicalPlan::Filter { input, predicate } => {
            if structural {
                expr_is_structurally_infallible(predicate)
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                expr_ok(predicate, &source)
            }
        }
        LogicalPlan::Project { input, exprs, .. } => {
            if structural {
                exprs.iter().all(expr_is_structurally_infallible)
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                exprs.iter().all(|e| {
                    expr_ok(e, &source)
                        || (outer_in_scope && is_bounded_decimal_sum_scale(e, input))
                })
            }
        }
        LogicalPlan::Sort { input, exprs } => {
            if structural {
                exprs
                    .iter()
                    .all(|s| expr_is_structurally_infallible(&s.expr))
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                exprs.iter().all(|s| expr_ok(&s.expr, &source))
            }
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } if matches!(join_type, JoinType::Inner | JoinType::Cross)
            || (outer_in_scope && !matches!(join_type, JoinType::Single)) =>
        {
            let Some(c) = condition.as_ref() else {
                return true;
            };
            if structural && !expr_is_structurally_infallible(c) {
                return false;
            }
            let ls = child_schema_ref(child_schemas, 0, left);
            let rs = child_schema_ref(child_schemas, 1, right);
            if structural {
                crate::support::bindings::is_simple_bound_equi_join_safe(c, &ls, &rs, true)
                    || goose_ir::split_join_condition_with(Some(c), &ls, &rs, |_| true)
                        .0
                        .iter()
                        .all(|(a, b)| {
                            a.data_type(&ls)
                                .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
                        })
            } else if join_exprs_safe_with_output(&ls, &rs, Some(schema), Some(c)) {
                true
            } else if outer_in_scope {
                let merged = ls.merge(&rs);
                expr_ok(c, &merged)
            } else {
                false
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } => {
            if !default_groups.is_empty() {
                return false;
            }
            if !outer_in_scope && !aggr_exprs.iter().all(|e| e == &goose_ir::count_star()) {
                return false;
            }
            if structural && !group_exprs.iter().all(expr_is_structurally_infallible) {
                return false;
            }
            let source = child_schema_ref(child_schemas, 0, input);
            goose_ir::plan::validate_default_groups_with_sets(
                default_groups,
                group_exprs,
                grouping_sets,
                &source,
                schema,
            )
            .is_ok()
                && (structural
                    || (group_exprs.iter().all(|e| expr_ok(e, &source))
                        && (!outer_in_scope
                            || aggr_exprs.iter().all(|e| {
                                expr_ok(e, &source)
                                    || matches!(
                                        e,
                                        Expr::Aggregate {
                                            func: AggFunc::Avg,
                                            args,
                                            filter,
                                            order_by,
                                            data_type: DataType::Float64,
                                            ..
                                        } if matches!(
                                            args.first().map(Expr::get_type),
                                            Some(DataType::Decimal(_, _))
                                        ) && args
                                            .iter()
                                            .chain(filter.as_deref())
                                            .chain(order_by.iter().map(|k| &k.expr))
                                            .all(|arg| expr_ok(arg, &source))
                                    )
                            }))))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit: None,
            ..
        } => {
            if !window_exprs.iter().all(|w| {
                w.func.is_rank()
                    && w.args.is_empty()
                    && w.filter.is_none()
                    && w.frame.is_none()
                    && (outer_in_scope || w.order_by.is_empty())
            }) {
                return false;
            }
            if structural {
                window_exprs
                    .iter()
                    .all(|w| w.partition_by.iter().all(expr_is_structurally_infallible))
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                window_exprs.iter().all(|w| {
                    w.partition_by
                        .iter()
                        .chain(w.order_by.iter().map(|k| &k.expr))
                        .all(|e| expr_ok(e, &source))
                })
            }
        }
        LogicalPlan::CteRef { id, schema } => cte_ok(*id, schema),
        _ => false,
    }
}

fn with_schema_refs<R>(child_schemas: &[Arc<Schema>], f: impl FnOnce(&[&Schema]) -> R) -> R {
    match child_schemas {
        [] => f(&[]),
        [s0] => f(&[s0.as_ref()]),
        [s0, s1] => f(&[s0.as_ref(), s1.as_ref()]),
        _ => {
            let refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
            f(&refs)
        }
    }
}

pub(crate) fn node_is_infallible(plan: &LogicalPlan, scope: &Scope) -> bool {
    node_infallible_inner(plan, false, false, None, |id, schema| {
        scope.get(&id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        })
    })
}

pub(crate) fn node_is_infallible_with_schemas(
    plan: &LogicalPlan,
    scope: &Scope,
    child_schemas: &[Arc<Schema>],
) -> bool {
    let cte_ok = |id, schema: &Schema| {
        scope.get(&id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        })
    };
    with_schema_refs(child_schemas, |refs| {
        node_infallible_inner(plan, false, false, Some(refs), cte_ok)
    })
}

pub(crate) fn node_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &SafeCtes) -> bool {
    node_infallible_inner(plan, true, false, None, |id, schema| {
        cte_safe.get(&id).is_some_and(|p| safe_replay(p, schema))
    })
}

pub(crate) fn node_is_structurally_infallible_with_schemas(
    plan: &LogicalPlan,
    cte_safe: &SafeCtes,
    child_schemas: &[Arc<Schema>],
) -> bool {
    let cte_ok = |id, schema: &Schema| cte_safe.get(&id).is_some_and(|p| safe_replay(p, schema));
    with_schema_refs(child_schemas, |refs| {
        node_infallible_inner(plan, true, false, Some(refs), cte_ok)
    })
}

fn node_infallible_with_memo_children(
    plan: &LogicalPlan,
    id: PlanId,
    structural: bool,
    memo: &PlanMemo,
) -> bool {
    let needs_schemas = match plan {
        LogicalPlan::Join { condition, .. } => condition.is_some(),
        LogicalPlan::Filter { .. } | LogicalPlan::Project { .. } | LogicalPlan::Sort { .. } => {
            !structural
        }
        LogicalPlan::Aggregate { .. } | LogicalPlan::Window { .. } => true,
        _ => false,
    };
    if !needs_schemas {
        return node_infallible_inner(plan, structural, false, None, |_, _| false);
    }
    let child_ids = memo.child_ids_of(id);
    match child_ids {
        [c0] => {
            let s0 = memo.schema_of(*c0);
            node_infallible_inner(plan, structural, false, Some(&[s0.as_ref()]), |_, _| false)
        }
        [c0, c1] => {
            let s0 = memo.schema_of(*c0);
            let s1 = memo.schema_of(*c1);
            node_infallible_inner(
                plan,
                structural,
                false,
                Some(&[s0.as_ref(), s1.as_ref()]),
                |_, _| false,
            )
        }
        _ => {
            let arcs: Vec<Arc<Schema>> = child_ids.iter().map(|&cid| memo.schema_of(cid)).collect();
            with_schema_refs(&arcs, |refs| {
                node_infallible_inner(plan, structural, false, Some(refs), |_, _| false)
            })
        }
    }
}

#[stacksafe::stacksafe]
fn plan_is_infallible_memo_impl(
    plan: &LogicalPlan,
    id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
    structural: bool,
) -> bool {
    // Never read or populate facts under a mismatched plan ID.
    let expected_children = match plan {
        LogicalPlan::WithCtes { ctes, .. } => ctes.len() + 1,
        _ => plan.children().len(),
    };
    if memo.child_ids_of(id).len() != expected_children {
        return false;
    }
    let fact = if structural {
        FACT_STRUCT_INFALLIBLE
    } else {
        FACT_INFALLIBLE
    };
    if let Some(cached) = memo.get_bool_fact(id, scope, fact) {
        return cached;
    }
    let result = match plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let (child_ids, body_id) = crate::support::bindings::cte_children(memo, id, ctes, body);
            let mut cur_scope = scope;
            let mut safe = true;
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for (i, def) in ctes.iter().enumerate() {
                let def_scope = memo.mask_scope(cur_scope, def.id);
                let def_id = child_ids[i];
                let prev_defs: Vec<_> = ctes[..i]
                    .iter()
                    .zip(&def_meta)
                    .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                    .collect();
                let child_env = CteEnv::push_defs(env, prev_defs);
                let def_safe = plan_is_infallible_memo_impl(
                    &def.plan, def_id, def_scope, &child_env, memo, structural,
                );
                safe &= def_safe;
                cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
                def_meta.push((def.id, def_id, def_scope));
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            safe && plan_is_infallible_memo_impl(
                body, body_id, cur_scope, &body_env, memo, structural,
            )
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            if let Some((def_plan_id, def_scope)) = memo.resolve_cte(scope, *cte_id) {
                let producer_safe =
                    if let Some(cached) = memo.get_bool_fact(def_plan_id, def_scope, fact) {
                        cached
                    } else if let Some((def_plan, def_env)) = env.resolve(def_plan_id, def_scope) {
                        plan_is_infallible_memo_impl(
                            def_plan,
                            def_plan_id,
                            def_scope,
                            def_env,
                            memo,
                            structural,
                        )
                    } else {
                        false
                    };
                producer_safe && safe_replay(&memo.schema_of(def_plan_id), schema)
            } else {
                false
            }
        }
        _ => {
            let mut node_ok = node_infallible_with_memo_children(plan, id, structural, memo);
            if node_ok {
                let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
                for (child, &cid) in plan.children().into_iter().zip(&child_ids) {
                    if !plan_is_infallible_memo_impl(child, cid, scope, env, memo, structural) {
                        node_ok = false;
                        break;
                    }
                }
            }
            node_ok
        }
    };
    memo.set_bool_fact(id, scope, fact, result);
    result
}

/// Memoized semantic infallibility check cached in [`PlanMemo`] across all optimizer passes.
pub(crate) fn plan_is_infallible_memo(
    plan: &LogicalPlan,
    id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
) -> bool {
    plan_is_infallible_memo_impl(plan, id, scope, env, memo, false)
}

/// Memoized structural infallibility check cached in [`PlanMemo`] across all optimizer passes.
pub(crate) fn plan_is_structurally_infallible_memo(
    plan: &LogicalPlan,
    id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
) -> bool {
    plan_is_infallible_memo_impl(plan, id, scope, env, memo, true)
}

#[stacksafe::stacksafe]
pub(crate) fn plan_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &mut SafeCtes) -> bool {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        let mut undo = Vec::with_capacity(ctes.len());
        let mut safe = true;
        for def in ctes {
            let prev = cte_safe.remove(&def.id);
            undo.push((def.id, prev));
            let def_safe = plan_is_structurally_infallible(&def.plan, cte_safe);
            safe &= def_safe;
            if def_safe {
                cte_safe.insert(def.id, Arc::new(def.plan.schema()));
            }
        }
        let body_safe = plan_is_structurally_infallible(body, cte_safe);
        restore_scope(cte_safe, undo);
        return safe && body_safe;
    }
    node_is_structurally_infallible(plan, cte_safe)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_structurally_infallible(child, cte_safe))
}

#[stacksafe::stacksafe]
pub(crate) fn is_guaranteed_single_row(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            default_groups,
            ..
        } => group_exprs.is_empty() && grouping_sets.is_empty() && default_groups.is_empty(),
        LogicalPlan::Project { input, .. } | LogicalPlan::WithCtes { body: input, .. } => {
            is_guaranteed_single_row(input)
        }
        LogicalPlan::Limit { fetch: Some(n), .. } => *n <= 1,
        _ => false,
    }
}

/// Whether `expr` (which may contain nested `EXISTS`, `IN (SELECT ...)`, or guaranteed-single-row
/// `ScalarSubquery` nodes) is semantically infallible under `scope`.
#[stacksafe::stacksafe]
pub(crate) fn expr_with_subqueries_infallible(
    expr: &Expr,
    schema: &Schema,
    scope: &mut Scope,
) -> bool {
    if !expr.any_expr(&mut |e| {
        matches!(
            e,
            Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        )
    }) {
        return expr_is_infallible_folded(expr, schema, true);
    }
    match expr {
        Expr::Exists { subquery, .. } => plan_is_infallible_subquery_mut(subquery, scope),
        Expr::InSubquery { expr, subquery, .. } => {
            expr_with_subqueries_infallible(expr, schema, scope)
                && plan_is_infallible_subquery_mut(subquery, scope)
        }
        Expr::ScalarSubquery(sub) => {
            is_guaranteed_single_row(sub) && plan_is_infallible_subquery_mut(sub, scope)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => expr_with_subqueries_infallible(expr, schema, scope),
        Expr::Cast {
            expr: inner,
            data_type: DataType::Float64,
        } => {
            inner
                .data_type(schema)
                .is_ok_and(|t| t.is_numeric() || t == DataType::Null)
                && expr_with_subqueries_infallible(inner, schema, scope)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } if op.is_comparison()
            || op.is_distinct_comparison()
            || op.is_logical()
            || (matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul)
                && matches!(data_type, DataType::Float32 | DataType::Float64)) =>
        {
            let types_ok = match (left.data_type(schema), right.data_type(schema)) {
                (Ok(a), Ok(b)) if op.is_logical() => {
                    (a == DataType::Boolean || a == DataType::Null)
                        && (b == DataType::Boolean || b == DataType::Null)
                }
                (Ok(a), Ok(b)) if op.is_comparison() || op.is_distinct_comparison() => {
                    a == b
                        || (a.is_numeric() && b.is_numeric())
                        || a == DataType::Null
                        || b == DataType::Null
                }
                (Ok(a), Ok(b)) => {
                    (a.is_numeric() || a == DataType::Null)
                        && (b.is_numeric() || b == DataType::Null)
                }
                _ => false,
            };
            types_ok
                && expr_with_subqueries_infallible(left, schema, scope)
                && expr_with_subqueries_infallible(right, schema, scope)
        }
        _ => false,
    }
}

#[stacksafe::stacksafe]
fn plan_is_infallible_in_scope_impl(
    plan: &LogicalPlan,
    scope: &mut Scope,
    outer_in_scope: bool,
) -> bool {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        let mut undo = Vec::with_capacity(ctes.len());
        let mut safe = true;
        for def in ctes {
            let prev = scope.remove(&def.id);
            undo.push((def.id, prev));
            let def_safe = plan_is_infallible_in_scope_impl(&def.plan, scope, outer_in_scope);
            safe &= def_safe;
            if def_safe {
                scope.insert(
                    def.id,
                    LogicalProperties {
                        infallible: true,
                        schema: Some(Arc::new(def.plan.schema())),
                        ..LogicalProperties::default()
                    },
                );
            }
        }
        let body_safe = plan_is_infallible_in_scope_impl(body, scope, outer_in_scope);
        restore_scope(scope, undo);
        return safe && body_safe;
    }
    if outer_in_scope && let LogicalPlan::Filter { input, predicate } = plan {
        let source = input.schema_ref();
        return expr_with_subqueries_infallible(predicate, &source, scope)
            && plan_is_infallible_in_scope_impl(input, scope, true);
    }
    let node_ok = node_infallible_inner(plan, false, outer_in_scope, None, |id, schema| {
        scope.get(&id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        })
    });
    node_ok
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_infallible_in_scope_impl(child, scope, outer_in_scope))
}

/// Semantic infallibility check for a subquery plan whose `OuterColumn` references are
/// bound by an enclosing scope.
#[stacksafe::stacksafe]
pub(crate) fn plan_is_infallible_subquery_mut(plan: &LogicalPlan, scope: &mut Scope) -> bool {
    plan_is_infallible_in_scope_impl(plan, scope, true)
}

pub(crate) fn derive_node_props(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
) -> LogicalProperties {
    if let LogicalPlan::CteRef { id, schema } = plan {
        return scope
            .get(id)
            .unwrap_or(&LogicalProperties::default())
            .for_cte_consumer(schema);
    }
    LogicalProperties::from_children(plan, child_props)
}

pub(crate) fn derive_node_props_with_output_schema(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
    child_schemas: &[Arc<Schema>],
    out_schema: Option<Arc<Schema>>,
) -> LogicalProperties {
    if matches!(plan, LogicalPlan::CteRef { .. }) {
        return derive_node_props(plan, scope, child_props);
    }
    with_schema_refs(child_schemas, |refs| match out_schema {
        Some(schema) => {
            LogicalProperties::from_children_with_output_schema(plan, child_props, refs, schema)
        }
        None => LogicalProperties::from_children_with_schemas(plan, child_props, refs),
    })
}

/// Two-pass O(N) analysis precomputing which CTE definitions in each `WithCtes`
/// node are reachable from the preserved side of a fallible outer/semi/anti/ASOF join,
/// plus precomputed per-node infallibility keyed by stable heap address.
#[derive(Default)]
pub struct CteBlockAnalysis {
    blocked_by_with: HashMap<usize, HashSet<u64>>,
    node_safe: HashMap<usize, bool>,
    cross_eq_cache: HashMap<usize, HashMap<[usize; 4], bool>>,
    pub(crate) bounds: BoundsCache,
    schema_lens: HashMap<usize, usize>,
}

struct CteAnalysisWalker<'a> {
    owner_of: HashMap<u64, usize>,
    blocked_by_with: HashMap<usize, HashSet<u64>>,
    subquery_ctes: Vec<usize>,
    memo: &'a mut PlanMemo,
}

impl CteAnalysisWalker<'_> {
    #[stacksafe::stacksafe]
    fn mark(
        &mut self,
        plan: &LogicalPlan,
        id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
        in_subquery: bool,
        blocked: bool,
    ) {
        let features = self.memo.features_of(id);
        if !features.intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER)) {
            return;
        }
        if let LogicalPlan::WithCtes { ctes, body } = plan {
            let (child_ids, body_id) =
                crate::support::bindings::cte_children(self.memo, id, ctes, body);
            let with_ptr = ctes.as_ptr() as usize;
            if in_subquery {
                self.subquery_ctes.push(with_ptr);
            }
            self.blocked_by_with.entry(with_ptr).or_default();
            let mut undo = Vec::with_capacity(ctes.len());
            let mut cur_scope = scope;
            let mut def_meta = Vec::with_capacity(ctes.len());
            for (i, def) in ctes.iter().enumerate() {
                let prev = self.owner_of.insert(def.id, with_ptr);
                undo.push((def.id, prev));
                let def_scope = self.memo.mask_scope(cur_scope, def.id);
                let def_id = child_ids[i];
                cur_scope = self.memo.extend_scope(cur_scope, def.id, def_id, def_scope);
                def_meta.push((def.id, def_id, def_scope));
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            self.mark(body, body_id, cur_scope, &body_env, in_subquery, blocked);
            for ((i, def), (cid, prev)) in ctes.iter().enumerate().zip(undo).rev() {
                match prev {
                    Some(owner) => {
                        self.owner_of.insert(cid, owner);
                    }
                    None => {
                        self.owner_of.remove(&cid);
                    }
                }
                let def_blocked = blocked
                    || self
                        .blocked_by_with
                        .get(&with_ptr)
                        .is_some_and(|s| s.contains(&def.id));
                let (_, def_id, def_scope) = def_meta[i];
                let prev_defs: Vec<_> = ctes[..i]
                    .iter()
                    .zip(&def_meta[..i])
                    .map(|(d, &(id0, pid0, sid0))| (id0, pid0, sid0, &d.plan))
                    .collect();
                let child_env = CteEnv::push_defs(env, prev_defs);
                self.mark(
                    &def.plan,
                    def_id,
                    def_scope,
                    &child_env,
                    in_subquery,
                    def_blocked,
                );
            }
            return;
        }
        let child_ids = self.memo.child_ids_of(id).to_vec();
        if features.intersects(PlanFeatures::HAS_SUBQUERY_OR_OUTER) {
            plan.visit_direct_subqueries(&mut |sub| {
                let sub_id = self.memo.intern(sub);
                self.mark(sub, sub_id, scope, env, true, blocked);
            });
        }
        if let LogicalPlan::CteRef { id: cte_id, .. } = plan {
            if blocked
                && let Some(&owner) = self.owner_of.get(cte_id)
                && let Some(set) = self.blocked_by_with.get_mut(&owner)
            {
                set.insert(*cte_id);
            }
            return;
        }
        match plan {
            LogicalPlan::Join {
                kind:
                    goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftAnti)
                    | goose_ir::JoinKind::Asof(_),
                left,
                right,
                ..
            } => {
                let right_safe =
                    plan_is_infallible_memo(right, child_ids[1], scope, env, self.memo);
                self.mark(right, child_ids[1], scope, env, in_subquery, blocked);
                self.mark(
                    left,
                    child_ids[0],
                    scope,
                    env,
                    in_subquery,
                    blocked || !right_safe,
                );
            }
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Right),
                left,
                right,
                ..
            } => {
                let left_safe = plan_is_infallible_memo(left, child_ids[0], scope, env, self.memo);
                self.mark(left, child_ids[0], scope, env, in_subquery, blocked);
                self.mark(
                    right,
                    child_ids[1],
                    scope,
                    env,
                    in_subquery,
                    blocked || !left_safe,
                );
            }
            LogicalPlan::Join { left, right, .. } => {
                let left_safe = plan_is_infallible_memo(left, child_ids[0], scope, env, self.memo);
                let right_safe =
                    plan_is_infallible_memo(right, child_ids[1], scope, env, self.memo);
                self.mark(
                    left,
                    child_ids[0],
                    scope,
                    env,
                    in_subquery,
                    blocked || !right_safe,
                );
                self.mark(
                    right,
                    child_ids[1],
                    scope,
                    env,
                    in_subquery,
                    blocked || !left_safe,
                );
            }
            _ => {
                for (child, &cid) in plan.children().into_iter().zip(&child_ids) {
                    self.mark(child, cid, scope, env, in_subquery, blocked);
                }
            }
        }
    }
}

impl CteBlockAnalysis {
    /// Lightweight memo-backed analysis: skips `pass1_safe` completely (infallibility comes from
    /// `PlanMemo::bool_facts`) and skips CTE blocking traversal when the plan contains no CTEs.
    pub fn analyze_with_memo(root: &LogicalPlan, root_id: PlanId, memo: &mut PlanMemo) -> Self {
        let features = memo.features_of(root_id);
        if !features.intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER)) {
            return Self::default();
        }
        let empty_env = CteEnv::empty();
        let mut walker = CteAnalysisWalker {
            owner_of: HashMap::new(),
            blocked_by_with: HashMap::new(),
            subquery_ctes: Vec::new(),
            memo,
        };
        walker.mark(root, root_id, ScopeId::EMPTY, &empty_env, false, false);
        for with_ptr in walker.subquery_ctes {
            walker.blocked_by_with.remove(&with_ptr);
        }
        Self {
            blocked_by_with: walker.blocked_by_with,
            ..Self::default()
        }
    }

    pub(crate) fn is_blocked(&self, with_ptr: usize, cte_id: u64) -> bool {
        self.blocked_by_with
            .get(&with_ptr)
            .is_none_or(|set| set.contains(&cte_id))
    }

    pub(crate) fn forget_with_ctes(&mut self, with_ptr: usize) {
        self.blocked_by_with.remove(&with_ptr);
    }

    pub fn get_cross_eq(&self, ptr: usize, spans: &[usize; 4]) -> Option<bool> {
        self.cross_eq_cache.get(&ptr)?.get(spans).copied()
    }

    pub(crate) fn set_cross_eq(&mut self, ptr: usize, spans: [usize; 4], val: bool) {
        self.cross_eq_cache
            .entry(ptr)
            .or_default()
            .insert(spans, val);
    }

    #[stacksafe::stacksafe]
    pub(crate) fn cached_schema_len(&mut self, plan: &LogicalPlan) -> usize {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&len) = self.schema_lens.get(&ptr) {
            return len;
        }
        let len = match plan {
            LogicalPlan::Join { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::CteRef { schema, .. } => schema.len(),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => self.cached_schema_len(input),
            LogicalPlan::WithCtes { body, .. } => self.cached_schema_len(body),
            _ => plan.schema_ref().len(),
        };
        self.schema_lens.insert(ptr, len);
        len
    }

    /// Taking or replacing a node invalidates every proof keyed by its address.
    pub fn forget_node(&mut self, plan: &LogicalPlan) -> Option<bool> {
        let ptr = std::ptr::from_ref(plan) as usize;
        self.schema_lens.remove(&ptr);
        self.bounds.forget_node(ptr);
        #[cfg(feature = "test-utils")]
        TEST_CROSS_INVALIDATE_STEPS.with(|c| c.set(c.get() + 1));
        self.cross_eq_cache.remove(&ptr);
        self.node_safe.remove(&ptr)
    }

    pub(crate) fn set_node_safe(&mut self, plan: &LogicalPlan, safe: bool) {
        self.node_safe
            .insert(plan as *const LogicalPlan as usize, safe);
    }

    pub(crate) fn has_node_safe(&self, plan: &LogicalPlan) -> bool {
        self.node_safe
            .contains_key(&(plan as *const LogicalPlan as usize))
    }

    #[stacksafe::stacksafe]
    pub fn forget_subtree(&mut self, plan: &LogicalPlan) {
        self.forget_node(plan);
        if let LogicalPlan::WithCtes { ctes, .. } = plan {
            self.blocked_by_with.remove(&(ctes.as_ptr() as usize));
        }
        plan.visit_direct_subqueries(&mut |sub| self.forget_subtree(sub));
        for child in plan.children() {
            self.forget_subtree(child);
        }
    }

    #[stacksafe::stacksafe]
    pub fn is_safe_plan(&mut self, plan: &LogicalPlan, scope: &mut Scope) -> bool {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&safe) = self.node_safe.get(&ptr) {
            return safe;
        }
        #[cfg(feature = "test-utils")]
        TEST_SAFETY_FALLBACK_NODES.with(|c| c.set(c.get() + 1));
        let safe = if let LogicalPlan::WithCtes { ctes, body } = plan {
            let mut undo = Vec::with_capacity(ctes.len());
            let mut all_safe = true;
            for def in ctes {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let def_safe = self.is_safe_plan(&def.plan, scope);
                all_safe &= def_safe;
                let props = LogicalProperties {
                    schema: Some(Arc::new(def.plan.schema())),
                    infallible: def_safe,
                    ..Default::default()
                };
                scope.insert(def.id, props);
            }
            let body_safe = self.is_safe_plan(body, scope);
            restore_scope(scope, undo);
            all_safe && body_safe
        } else if let LogicalPlan::Filter { input, predicate } = plan {
            expr_is_infallible(predicate, Some(&input.schema_ref()))
                && self.is_safe_plan(input, scope)
        } else {
            node_is_infallible(plan, scope)
                && plan
                    .children()
                    .into_iter()
                    .all(|child| self.is_safe_plan(child, scope))
        };
        self.node_safe.insert(ptr, safe);
        safe
    }
}
