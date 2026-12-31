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

use std::cell::OnceCell;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::MAX_DOMAIN_RANGES;
use goose_ir::properties::NumericBound;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::column_slot;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_exprs;

use crate::rules::canonicalize::expr::SlotIndexRef;
use crate::rules::canonicalize::expr::canonicalize_conjunct_list_lazy;
use crate::rules::canonicalize::expr::canonicalize_expr_with_lazy_index;
use crate::rules::canonicalize::expr::check_expr_canonical;
use crate::rules::canonicalize::expr::compatible_cmp_types;
use crate::support::bindings::memo_node_expr_schema;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::same_physical_expr;
use crate::support::bindings::scan_schema;
use crate::support::bindings::skip_trivial_expr_node;
use crate::support::bindings::total;

fn expr_may_need_bounds(expr: &Expr) -> bool {
    expr.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul,
                left,
                right,
                ..
            } if matches!(right.as_ref(), Expr::Literal(_))
                && matches!(
                    left.as_ref(),
                    Expr::BinaryExpr {
                        op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul,
                        ..
                    }
                )
        )
    })
}

fn plan_node_may_need_bounds(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Filter { predicate, .. } => expr_may_need_bounds(predicate),
        LogicalPlan::Project { exprs, .. } => exprs.iter().any(expr_may_need_bounds),
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => {
            group_exprs.iter().any(expr_may_need_bounds)
                || aggr_exprs.iter().any(expr_may_need_bounds)
        }
        LogicalPlan::Window { window_exprs, .. } => window_exprs
            .iter()
            .any(|w| w.expressions().any(expr_may_need_bounds)),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().any(|s| expr_may_need_bounds(&s.expr)),
        LogicalPlan::Unnest {
            exprs, outer_on, ..
        } => {
            exprs.iter().any(expr_may_need_bounds)
                || outer_on.as_ref().is_some_and(expr_may_need_bounds)
        }
        _ => false,
    }
}

/// Reduces a filter whose two sides constrain one column to a single equivalent predicate.
/// Only a complete filter can discard UNKNOWN. Leave subexpressions, including the
/// operands of NOT and OR, intact even when their TRUE sets are empty.
pub(crate) fn simplify_filter_domain(predicate: &Expr, schema: &Schema) -> Option<Expr> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = predicate
    else {
        return None;
    };
    if !op.is_logical() {
        return None;
    }
    let (i, a) = ProvenDomain::from_predicate(left, schema)?;
    let (j, b) = ProvenDomain::from_predicate(right, schema)?;
    if i != j || a.ranges().len() > MAX_DOMAIN_RANGES || b.ranges().len() > MAX_DOMAIN_RANGES {
        return None;
    }
    let d = if *op == BinaryOp::And {
        a.intersect(&b)
    } else {
        a.union(&b)
    };
    if d.is_empty() {
        return Some(lit(false));
    }
    if let Some(v) = d.singleton_literal() {
        return Some(resolved_col_ref(schema, i)?.eq(Expr::Literal(v)));
    }
    // When both sides prove the same domain, keep a single predicate such as an IN list
    // instead of a pair of bounds.
    let left_is_pair = matches!(left.as_ref(), Expr::BinaryExpr { op, .. } if op.is_logical());
    if d == b && (d != a || left_is_pair) {
        Some((**right).clone())
    } else if d == a {
        Some((**left).clone())
    } else {
        None
    }
}

/// Collapses a `Filter` whose predicate is a boolean/null literal or an inverted `BETWEEN`
/// range into either its child plan or an empty `Values` relation.
fn collapse_literal_filter(
    input: &mut LogicalPlan,
    predicate: &Expr,
    child_id: PlanId,
    memo: &mut PlanMemo,
    contradictory: bool,
) -> Option<(LogicalPlan, PlanId)> {
    if matches!(predicate, Expr::Literal(ScalarValue::Boolean(true))) {
        return Some((input.take(), child_id));
    }
    if matches!(
        predicate,
        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
    ) || contradictory
    {
        let in_schema = memo.schema_of(child_id);
        let empty_plan = LogicalPlan::empty((*in_schema).clone());
        let out_id = memo.intern_with_children(&empty_plan, &[]);
        return Some((empty_plan, out_id));
    }
    None
}

pub(crate) fn canonicalize_plan_node_lazy(
    mut node: LogicalPlan,
    node_id: PlanId,
    child_ids: &[PlanId],
    memo: &mut PlanMemo,
    scope: ScopeId,
    env: &CteEnv<'_>,
) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), IrError> {
    let mut changed = false;

    if let LogicalPlan::TableScan(spec) = &mut node {
        if spec.filters.is_empty() {
            return Ok((Transformed::no(node), Some(node_id)));
        }
        let owned_schema;
        let schema: &Schema = if !spec.has_sub_columns()
            && spec.schema.fields.iter().all(|f| f.qualifier.is_some())
        {
            &spec.schema
        } else {
            owned_schema = scan_schema(spec);
            &owned_schema
        };
        let index_cell: OnceCell<SchemaSlotIndex<'_>> = OnceCell::new();
        for filter in &mut spec.filters {
            let res = canonicalize_expr_with_lazy_index(filter.take(), schema, &index_cell, None)?;
            *filter = res.data;
            changed |= res.transformed;
        }
        if canonicalize_scan_filters_lazy(&mut spec.filters, schema, &index_cell)? {
            changed = true;
        }
        let out_id = if changed {
            Some(memo.intern_with_children(&node, &[]))
        } else {
            Some(node_id)
        };
        return Ok((
            Transformed {
                data: node,
                transformed: changed,
            },
            out_id,
        ));
    }

    if !skip_trivial_expr_node(&node) {
        let lazy_props: Option<Arc<LogicalProperties>> =
            if child_ids.len() == 1 && plan_node_may_need_bounds(&node) {
                let child = node.children()[0];
                Some(memo.properties_with_env(child, child_ids[0], scope, env))
            } else {
                None
            };
        let schema = memo_node_expr_schema(&node, node_id, child_ids, memo);
        let col_bounds = |col_slot: usize| -> Option<NumericBound> {
            lazy_props.as_deref()?.domain(col_slot)?.to_numeric_bound()
        };
        let bounds_fn: Option<&dyn Fn(usize) -> Option<NumericBound>> = lazy_props
            .as_ref()
            .map(|_| &col_bounds as &dyn Fn(usize) -> Option<NumericBound>);
        let index_cell: OnceCell<SchemaSlotIndex<'_>> = OnceCell::new();
        let expr_res = transform_plan_exprs(node, &mut |expr| {
            canonicalize_expr_with_lazy_index(expr, &schema, &index_cell, bounds_fn)
        })?;
        node = expr_res.data;
        changed |= expr_res.transformed;
    }

    let mut filter_child_id: Option<PlanId> = None;
    match &mut node {
        LogicalPlan::TableScan(_) => {}
        LogicalPlan::Filter { input, predicate } => {
            let mut cur_cid = child_ids[0];
            if let LogicalPlan::Filter {
                input: inner,
                predicate: prior,
            } = input.as_mut()
            {
                let inner_plan = inner.take();
                let combined = prior.take().and(predicate.take());
                let inner_id = memo.child_ids_of(cur_cid)[0];
                let inner_props = memo.properties_with_env(&inner_plan, inner_id, scope, env);
                let inner_schema = inner_props
                    .schema
                    .as_deref()
                    .map(std::borrow::Cow::Borrowed)
                    .unwrap_or_else(|| inner_plan.schema_ref());
                let col_bounds = |col_slot: usize| -> Option<NumericBound> {
                    inner_props.domain(col_slot)?.to_numeric_bound()
                };
                let index_cell: OnceCell<SchemaSlotIndex<'_>> = OnceCell::new();
                let canon = canonicalize_expr_with_lazy_index(
                    combined,
                    &inner_schema,
                    &index_cell,
                    Some(&col_bounds),
                )?;
                **input = inner_plan;
                *predicate = canon.data;
                cur_cid = inner_id;
                changed = true;
            }
            let in_schema = memo.schema_of(cur_cid);
            while let Some(reduced) = simplify_filter_domain(predicate, &in_schema) {
                *predicate = reduced;
                changed = true;
            }
            let contradictory_between = is_contradictory_filter_between(predicate, &in_schema);
            if let Some((collapsed, out_id)) =
                collapse_literal_filter(input, predicate, cur_cid, memo, contradictory_between)
            {
                return Ok((Transformed::yes(collapsed), Some(out_id)));
            }
            filter_child_id = Some(cur_cid);
        }
        LogicalPlan::Limit {
            input,
            skip: 0,
            fetch: None,
        } => {
            return Ok((Transformed::yes(input.take()), Some(child_ids[0])));
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if is_exact_identity_project(input, exprs, schema) {
                return Ok((Transformed::yes(input.take()), Some(child_ids[0])));
            }
        }
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            ..
        } if matches!(
            condition.as_ref(),
            Some(Expr::Literal(ScalarValue::Boolean(true)))
        ) =>
        {
            *condition = None;
            changed = true;
        }
        _ => {}
    }

    let out_id = if !changed {
        Some(node_id)
    } else if let Some(cid) = filter_child_id {
        Some(memo.intern_with_children(&node, &[cid]))
    } else {
        Some(memo.intern_with_children(&node, child_ids))
    };
    Ok((
        Transformed {
            data: node,
            transformed: changed,
        },
        out_id,
    ))
}

/// Input schema against which a plan node's own expressions bind.
pub(crate) fn node_expr_schema(plan: &LogicalPlan) -> Schema {
    match plan {
        LogicalPlan::TableScan(spec) => scan_schema(spec),
        LogicalPlan::Join { left, right, .. } => left.schema().merge(&right.schema()),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Unnest { input, .. } => input.schema(),
        _ => plan.schema(),
    }
}

fn is_exact_identity_project(input: &LogicalPlan, exprs: &[Expr], schema: &Schema) -> bool {
    let input_schema = input.schema_ref();
    exprs.len() == input_schema.len()
        && *schema == *input_schema
        && exprs.iter().enumerate().all(|(i, e)| {
            schema.field(i).qualifier == input_schema.field(i).qualifier
                && column_slot(e, &input_schema) == Some(i)
        })
}

fn is_contradictory_filter_between(predicate: &Expr, schema: &Schema) -> bool {
    let Expr::Between {
        expr,
        low,
        high,
        negated: false,
    } = predicate
    else {
        return false;
    };
    let (Expr::Literal(lo), Expr::Literal(hi)) = (low.as_ref(), high.as_ref()) else {
        return false;
    };
    if lo.is_null() || hi.is_null() || lo.data_type() != hi.data_type() {
        return false;
    }
    let Ok(expr_ty) = expr.data_type(schema) else {
        return false;
    };
    compatible_cmp_types(&expr_ty, &lo.data_type()) && total(expr, schema) && lo > hi
}

fn canonicalize_scan_filters(filters: &mut Vec<Expr>, schema: &Schema) -> Result<bool, IrError> {
    let index_cell = OnceCell::new();
    canonicalize_scan_filters_lazy(filters, schema, &index_cell)
}

fn canonicalize_scan_filters_lazy<'a>(
    filters: &mut Vec<Expr>,
    schema: &'a Schema,
    index_cell: &OnceCell<SchemaSlotIndex<'a>>,
) -> Result<bool, IrError> {
    let index_ref = SlotIndexRef::Lazy(index_cell);
    if filters.is_empty() {
        return Ok(false);
    }
    let needs_flatten = filters.iter().any(|f| {
        matches!(
            f,
            Expr::BinaryExpr {
                op: BinaryOp::And,
                ..
            } | Expr::Literal(ScalarValue::Boolean(true))
        )
    });
    if !needs_flatten {
        return Ok(canonicalize_conjunct_list_lazy(filters, schema, index_ref));
    }
    let original = filters.clone();
    let mut flat = Vec::with_capacity(filters.len());
    for f in filters.drain(..) {
        for part in split_conjunction(f) {
            if !matches!(part, Expr::Literal(ScalarValue::Boolean(true))) {
                flat.push(part);
            }
        }
    }
    canonicalize_conjunct_list_lazy(&mut flat, schema, index_ref);
    *filters = flat;
    let changed = filters.len() != original.len()
        || filters
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b));
    Ok(changed)
}

/// Checks plan-level canonical invariants on a single operator node (excluding
/// child recursion, handled by [`crate::verify::verify_canonical`]), returning
/// a diagnostic reason on the first violation.
pub(crate) fn check_plan_node_canonical(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            let schema = scan_schema(spec);
            let mut normalized = spec.filters.clone();
            if canonicalize_scan_filters(&mut normalized, &schema).unwrap_or(false) {
                return Some(format!(
                    "non-canonical TableScan({}) filters: {:?}",
                    spec.table_name,
                    spec.filters
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                ));
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            if matches!(input.as_ref(), LogicalPlan::Filter { .. }) {
                return Some("stacked Filter(Filter(...)) is not canonical".to_owned());
            }
            if matches!(
                predicate,
                Expr::Literal(ScalarValue::Boolean(_) | ScalarValue::Null(_))
            ) {
                return Some(format!(
                    "Filter with literal predicate `{predicate}` is not canonical"
                ));
            }
            if is_contradictory_filter_between(predicate, &input.schema_ref()) {
                return Some(format!(
                    "Filter with contradictory BETWEEN `{predicate}` is not canonical"
                ));
            }
        }
        LogicalPlan::Limit {
            skip: 0,
            fetch: None,
            ..
        } => {
            return Some("no-op Limit(skip=0, fetch=None) is not canonical".to_owned());
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if is_exact_identity_project(input, exprs, schema) {
                return Some("exact-schema identity Project is not canonical".to_owned());
            }
        }
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition: Some(Expr::Literal(ScalarValue::Boolean(true))),
            ..
        } => {
            return Some(
                "Inner/Cross Join with literal `true` condition is not canonical".to_owned(),
            );
        }
        _ => {}
    }

    if !matches!(
        plan,
        LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Values { .. }
    ) {
        let schema = node_expr_schema(plan);
        let index = SchemaSlotIndex::new(&schema);
        if let Some(err) = check_plan_direct_exprs(plan, &schema, &index) {
            return Some(err);
        }
    }

    None
}

fn check_plan_direct_exprs(
    plan: &LogicalPlan,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> Option<String> {
    let check = |expr: &Expr| check_expr_canonical(expr, schema, index);
    match plan {
        LogicalPlan::TableScan(spec) => spec.filters.iter().find_map(check),
        LogicalPlan::Filter { predicate, .. } => check(predicate),
        LogicalPlan::Project { exprs, .. } => exprs.iter().find_map(check),
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => group_exprs.iter().chain(aggr_exprs).find_map(check),
        LogicalPlan::Join {
            kind, condition, ..
        } => {
            let kind_err = match kind {
                JoinKind::Regular(_) => None,
                JoinKind::Asof(asof) => check(&asof.left_time).or_else(|| check(&asof.right_time)),
                JoinKind::MarkIn(mark_in) => {
                    check(&mark_in.left_expr).or_else(|| check(&mark_in.right_expr))
                }
            };
            kind_err.or_else(|| condition.as_ref().and_then(check))
        }
        LogicalPlan::Sort { exprs, .. } => exprs.iter().find_map(|k| check(&k.expr)),
        LogicalPlan::Window { window_exprs, .. } => window_exprs.iter().find_map(|w| {
            w.args
                .iter()
                .chain(&w.partition_by)
                .find_map(check)
                .or_else(|| w.order_by.iter().find_map(|k| check(&k.expr)))
                .or_else(|| w.filter.as_deref().and_then(check))
        }),
        LogicalPlan::Unnest {
            exprs, outer_on, ..
        } => exprs.iter().chain(outer_on).find_map(check),
        LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. }
        | LogicalPlan::CteRef { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Values { .. } => None,
    }
}
