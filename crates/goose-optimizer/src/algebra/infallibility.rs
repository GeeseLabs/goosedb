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
use goose_ir::StatisticsProvider;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::cte_replay_slots;
use goose_ir::properties::sum_bounds;

use crate::MemoFactTag;

// Retained while MemoFactTag lives in lib.rs.
const _: [u8; 3] = [
    MemoFactTag::Infallible as u8,
    MemoFactTag::StructInfallible as u8,
    MemoFactTag::EquivSafeInv as u8,
];

// ---------------------------------------------------------------------------
// 2. Subquery infallibility, properties, and per-pass pushdown cache
// ---------------------------------------------------------------------------

pub type Scope = HashMap<u64, LogicalProperties>;

/// Context for subquery infallibility proofs, carrying lexical CTE properties plus
/// optional statistics and `PlanMemo` for sound `SUM` overflow proofs via `sum_bounds`.
pub(crate) struct InfallibilityCtx<'a> {
    pub(crate) scope: &'a mut Scope,
    pub(crate) cte_plans: HashMap<u64, &'a LogicalPlan>,
    pub(crate) stats: Option<&'a dyn StatisticsProvider>,
    pub(crate) memo: &'a mut PlanMemo,
}

impl<'a> InfallibilityCtx<'a> {
    pub(crate) fn new(
        scope: &'a mut Scope,
        stats: Option<&'a dyn StatisticsProvider>,
        memo: &'a mut PlanMemo,
    ) -> Self {
        Self {
            scope,
            cte_plans: HashMap::new(),
            stats,
            memo,
        }
    }
}

/// Retained for internal pushdown context compatibility.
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

fn safe_replay(producer: &Schema, consumer: &Schema) -> bool {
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
    let Expr::Column { id: mut col_id, .. } = *col_expr else {
        return false;
    };
    let mut cur = input;
    loop {
        match cur {
            LogicalPlan::Project {
                input: child,
                exprs,
                schema,
            } => {
                let Some(slot) = schema.index_of_id(col_id) else {
                    return false;
                };
                let Some(Expr::Column { id: next_id, .. }) = exprs.get(slot) else {
                    return false;
                };
                col_id = *next_id;
                cur = child;
            }
            LogicalPlan::Filter { input: child, .. } => {
                cur = child;
            }
            _ => break,
        }
    }
    let LogicalPlan::Aggregate {
        aggr_exprs,
        group_exprs,
        grouping_sets,
        schema: agg_schema,
        ..
    } = cur
    else {
        return false;
    };
    let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
    agg_schema
        .fields
        .iter()
        .skip(key_count)
        .zip(aggr_exprs.iter())
        .any(|(field, agg)| {
            field.column_id() == col_id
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

/// Conservative structural infallibility helper used by `InlineCte`.
pub(crate) fn expr_is_structurally_infallible(expr: &Expr) -> bool {
    expr.is_infallible_with(
        None,
        true,
        &|f| matches!(f, ScalarFunc::ExtractEpoch | ScalarFunc::TryStrptime),
        None,
    )
}

fn subquery_node_is_infallible(plan: &LogicalPlan, ctx: &mut InfallibilityCtx<'_>) -> bool {
    let expr_ok = |e: &Expr, schema: &Schema| expr_is_infallible_folded(e, schema, true);
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(|e| expr_ok(e, &s.schema)),
        LogicalPlan::Values { .. } | LogicalPlan::Limit { .. } | LogicalPlan::Union { .. } => true,
        LogicalPlan::Filter { input, predicate } => expr_ok(predicate, &input.schema_ref()),
        LogicalPlan::Project { input, exprs, .. } => {
            let source = input.schema_ref();
            exprs
                .iter()
                .all(|e| expr_ok(e, &source) || is_bounded_decimal_sum_scale(e, input))
        }
        LogicalPlan::Sort { input, exprs } => {
            let source = input.schema_ref();
            exprs.iter().all(|s| expr_ok(&s.expr, &source))
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } if !matches!(join_type, JoinType::Single) => {
            let Some(c) = condition.as_ref() else {
                return true;
            };
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            if join_exprs_safe_with_output(&ls, &rs, Some(schema), Some(c)) {
                true
            } else {
                let merged = ls.merge(&rs);
                expr_ok(c, &merged)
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
            let source = input.schema_ref();
            if goose_ir::plan::validate_default_groups_with_sets(
                default_groups,
                group_exprs,
                grouping_sets,
                &source,
                schema,
            )
            .is_err()
                || !group_exprs.iter().all(|e| expr_ok(e, &source))
            {
                return false;
            }
            aggr_exprs.iter().all(|e| {
                if expr_ok(e, &source) {
                    return true;
                }
                match e {
                    Expr::Aggregate {
                        func: AggFunc::Avg,
                        args,
                        filter,
                        order_by,
                        data_type: DataType::Float64,
                        ..
                    } => {
                        matches!(
                            args.first().map(Expr::get_type),
                            Some(DataType::Decimal(_, _))
                        ) && args
                            .iter()
                            .chain(filter.as_deref())
                            .chain(order_by.iter().map(|k| &k.expr))
                            .all(|arg| expr_ok(arg, &source))
                    }
                    Expr::Aggregate {
                        func: AggFunc::Sum,
                        args,
                        filter,
                        order_by,
                        data_type,
                        ..
                    } if args.len() == 1
                        && args
                            .iter()
                            .chain(filter.as_deref())
                            .chain(order_by.iter().map(|k| &k.expr))
                            .all(|arg| expr_ok(arg, &source)) =>
                    {
                        sum_bounds(
                            &args[0],
                            data_type,
                            input,
                            &ctx.cte_plans,
                            ctx.stats,
                            ctx.memo,
                        )
                        .is_some()
                    }
                    _ => false,
                }
            })
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit: None,
            ..
        } => {
            if !window_exprs.iter().all(|w| {
                w.func.is_rank() && w.args.is_empty() && w.filter.is_none() && w.frame.is_none()
            }) {
                return false;
            }
            let source = input.schema_ref();
            window_exprs.iter().all(|w| {
                w.partition_by
                    .iter()
                    .chain(w.order_by.iter().map(|k| &k.expr))
                    .all(|e| expr_ok(e, &source))
            })
        }
        LogicalPlan::CteRef { id, schema } => ctx.scope.get(id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        }),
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
/// `ScalarSubquery` nodes) is semantically infallible under `ctx`.
#[stacksafe::stacksafe]
pub(crate) fn expr_with_subqueries_infallible<'a>(
    expr: &'a Expr,
    schema: &Schema,
    ctx: &mut InfallibilityCtx<'a>,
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
        Expr::Exists { subquery, .. } => plan_is_infallible_subquery_mut(subquery, ctx),
        Expr::InSubquery { expr, subquery, .. } => {
            expr_with_subqueries_infallible(expr, schema, ctx)
                && plan_is_infallible_subquery_mut(subquery, ctx)
        }
        Expr::ScalarSubquery(sub) => {
            is_guaranteed_single_row(sub) && plan_is_infallible_subquery_mut(sub, ctx)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => expr_with_subqueries_infallible(expr, schema, ctx),
        Expr::Cast {
            expr: inner,
            data_type: DataType::Float64,
        } => {
            inner
                .data_type(schema)
                .is_ok_and(|t| t.is_numeric() || t == DataType::Null)
                && expr_with_subqueries_infallible(inner, schema, ctx)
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
                && expr_with_subqueries_infallible(left, schema, ctx)
                && expr_with_subqueries_infallible(right, schema, ctx)
        }
        _ => false,
    }
}

/// Semantic infallibility check for a subquery plan whose `OuterColumn` references are
/// bound by an enclosing scope.
#[stacksafe::stacksafe]
pub(crate) fn plan_is_infallible_subquery_mut<'a>(
    plan: &'a LogicalPlan,
    ctx: &mut InfallibilityCtx<'a>,
) -> bool {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        let mut undo = Vec::with_capacity(ctes.len());
        let mut undo_plans = Vec::with_capacity(ctes.len());
        let mut safe = true;
        for def in ctes {
            let prev = ctx.scope.remove(&def.id);
            undo.push((def.id, prev));
            let prev_plan = ctx.cte_plans.remove(&def.id);
            undo_plans.push((def.id, prev_plan));
            let def_safe = plan_is_infallible_subquery_mut(&def.plan, ctx);
            safe &= def_safe;
            ctx.cte_plans.insert(def.id, &def.plan);
            if def_safe {
                ctx.scope.insert(
                    def.id,
                    LogicalProperties {
                        infallible: true,
                        schema: Some(Arc::new(def.plan.schema())),
                        ..LogicalProperties::default()
                    },
                );
            }
        }
        let body_safe = plan_is_infallible_subquery_mut(body, ctx);
        restore_scope(ctx.scope, undo);
        restore_scope(&mut ctx.cte_plans, undo_plans);
        return safe && body_safe;
    }
    if let LogicalPlan::Filter { input, predicate } = plan {
        let source = input.schema_ref();
        return expr_with_subqueries_infallible(predicate, &source, ctx)
            && plan_is_infallible_subquery_mut(input, ctx);
    }
    let node_ok = subquery_node_is_infallible(plan, ctx);
    node_ok
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_infallible_subquery_mut(child, ctx))
}

pub(crate) fn derive_node_props(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: &[Arc<LogicalProperties>],
) -> LogicalProperties {
    if let LogicalPlan::CteRef { id, schema } = plan {
        return scope
            .get(id)
            .unwrap_or(&LogicalProperties::default())
            .for_cte_consumer(schema);
    }
    LogicalProperties::from_shared(plan, child_props)
}

pub(crate) fn derive_node_props_with_output_schema(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: &[Arc<LogicalProperties>],
    child_schemas: &[Arc<Schema>],
    out_schema: Option<Arc<Schema>>,
) -> LogicalProperties {
    if matches!(plan, LogicalPlan::CteRef { .. }) {
        return derive_node_props(plan, scope, child_props);
    }
    with_schema_refs(child_schemas, |refs| match out_schema {
        Some(schema) => LogicalProperties::from_shared_children(plan, child_props, refs, schema),
        None => LogicalProperties::from_shared_with_schemas(plan, child_props, refs),
    })
}

/// Per-pass pushdown cache keyed by stable node address (untouched memo hints).
#[derive(Default)]
pub struct CteBlockAnalysis {
    untouched: HashSet<usize>,
}

impl CteBlockAnalysis {
    /// Under one-way algebraic refinement, CTE definitions are never blocked by errors on
    /// sibling join sides; returns an empty per-pass cache in O(1).
    pub fn analyze_with_memo(_root: &LogicalPlan, _root_id: PlanId, _memo: &mut PlanMemo) -> Self {
        Self::default()
    }

    pub(crate) fn is_blocked(&self, _with_ptr: usize, _cte_id: u64) -> bool {
        false
    }

    /// Taking or replacing a node invalidates every cache entry keyed by its address.
    pub fn forget_node(&mut self, plan: &LogicalPlan) -> bool {
        let ptr = std::ptr::from_ref(plan) as usize;
        self.untouched.remove(&ptr)
    }

    pub(crate) fn mark_untouched(&mut self, plan: &LogicalPlan) {
        self.untouched.insert(plan as *const LogicalPlan as usize);
    }

    pub(crate) fn is_untouched(&self, plan: &LogicalPlan) -> bool {
        self.untouched
            .contains(&(plan as *const LogicalPlan as usize))
    }

    #[stacksafe::stacksafe]
    pub fn forget_subtree(&mut self, plan: &LogicalPlan) {
        self.forget_node(plan);
        plan.visit_direct_subqueries(&mut |sub| self.forget_subtree(sub));
        for child in plan.children() {
            self.forget_subtree(child);
        }
    }
}
