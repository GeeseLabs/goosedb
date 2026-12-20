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

//! Cost-based eager deduplication pushdown below inner dimension joins.
//!
//! Rewrites a duplicate-eliminating `Aggregate(groups, aggr_exprs: [])` over an
//! inner equi-join `(Fact ⋈ Dim)` into:
//! `Aggregate(groups, []) -> Project -> (Aggregate(fact_keys, [])(Fact) ⋈ Dim)`
//! whenever deduplicating the fact side on its join + grouping keys is estimated
//! to cost less than joining raw fact rows against the wider dimension stream.
//!
//! Semantic invariants:
//! - Strictly limited to `aggr_exprs.is_empty()`, `grouping_sets.is_empty()`, and
//!   `default_groups.is_empty()`.
//! - Strictly limited to `JoinKind::Regular(JoinType::Inner)` with pure same-type equi-join
//!   predicates (outer joins, semi/anti/mark joins, ASOF joins, and non-equi filters are never
//!   rewritten).
//! - All pushed fact-side expressions and inlined projection expressions must be infallible on the
//!   fact schema so pushdown cannot introduce or drop errors.
//! - When the `DISTINCT` feeds a duplicate-insensitive join build side (`LeftSemi`, `LeftAnti`,
//!   `LeftMark`, `LeftMarkIn`, `MarkIn`) and every unwrapped dimension join is non-expanding on its
//!   join key, the redundant outer `Aggregate` above the dimension join is omitted.

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::column_slot;
use goose_ir::split_join_condition;
use goose_ir::stats::cardinality::DEFAULT_BASE_ROWS;
use goose_ir::stats::estimate_predicate_selectivity;
use goose_ir::stats::literal_domain;
use goose_ir::stats::scan_cardinality;

use crate::OptimizerRule;

pub struct EagerDistinctPushdown;

fn is_duplicate_insensitive_right(kind: &JoinKind, condition: Option<&Expr>) -> bool {
    if !condition.is_none_or(Expr::is_deterministic_scalar) {
        return false;
    }
    match kind {
        JoinKind::Regular(
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn,
        ) => true,
        JoinKind::MarkIn(spec) => {
            spec.left_expr.is_deterministic_scalar() && spec.right_expr.is_deterministic_scalar()
        }
        _ => false,
    }
}

#[stacksafe::stacksafe]
fn rewrite_eager_distinct(
    mut node: LogicalPlan,
    dup_insensitive: bool,
    stats: &dyn StatisticsProvider,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let mut changed = false;
    match &mut node {
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let right_insensitive = is_duplicate_insensitive_right(kind, condition.as_ref());
            let left_insensitive = right_insensitive && dup_insensitive;
            let l = rewrite_eager_distinct(left.take(), left_insensitive, stats)?;
            let r = rewrite_eager_distinct(right.take(), right_insensitive, stats)?;
            changed |= l.transformed || r.transformed;
            **left = l.data;
            **right = r.data;
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let child_insensitive =
                dup_insensitive && exprs.iter().all(Expr::is_deterministic_scalar);
            let child = rewrite_eager_distinct(input.take(), child_insensitive, stats)?;
            changed |= child.transformed;
            **input = child.data;
        }
        LogicalPlan::Filter { input, predicate } => {
            let child_insensitive = dup_insensitive && predicate.is_deterministic_scalar();
            let child = rewrite_eager_distinct(input.take(), child_insensitive, stats)?;
            changed |= child.transformed;
            **input = child.data;
        }
        LogicalPlan::WithCtes { ctes, body } => {
            for cte in ctes.iter_mut() {
                let d = rewrite_eager_distinct(cte.plan.take(), false, stats)?;
                changed |= d.transformed;
                cte.plan = d.data;
            }
            let b = rewrite_eager_distinct(body.take(), dup_insensitive, stats)?;
            changed |= b.transformed;
            **body = b.data;
        }
        _ => {
            let t = goose_ir::tree::try_map_plan_children(node.take(), |child| {
                rewrite_eager_distinct(child, false, stats)
            })?;
            changed |= t.transformed;
            node = t.data;
        }
    }

    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema,
    } = &node
    else {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    };
    if !aggr_exprs.is_empty()
        || !grouping_sets.is_empty()
        || !default_groups.is_empty()
        || group_exprs.is_empty()
        || schema.fields.len() != group_exprs.len()
        || !schema
            .fields
            .iter()
            .enumerate()
            .all(|(i, f)| schema.index_of_id(f.column_id()) == Some(i))
    {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    }
    let Some((mut pushed, dim_non_expanding)) =
        push_distinct_below_join(input.as_ref(), group_exprs.as_slice(), stats)?
    else {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    };
    let pushed_schema = pushed.schema();
    if pushed_schema.fields.len() != schema.fields.len()
        || pushed_schema
            .fields
            .iter()
            .zip(&schema.fields)
            .any(|(a, b)| a.data_type != b.data_type || a.nullable != b.nullable)
    {
        return Ok(Transformed {
            data: node,
            transformed: changed,
        });
    }
    let schema = schema.clone();
    if dup_insensitive
        && dim_non_expanding
        && let LogicalPlan::Project {
            input: join_input,
            exprs,
            schema: proj_schema,
        } = &mut pushed
        && exprs
            .iter()
            .all(|e| total_on_schema(e, &join_input.schema_ref()) && e.is_deterministic_scalar())
    {
        *proj_schema = schema;
        return Ok(Transformed::yes(pushed));
    }
    let outer_groups = pushed_schema.fields.iter().map(col_ref).collect();
    Ok(Transformed::yes(LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(pushed),
        group_exprs: outer_groups,
        grouping_sets: Vec::new(),
        aggr_exprs: Vec::new(),
        schema,
    }))
}

impl OptimizerRule for EagerDistinctPushdown {
    fn name(&self) -> &'static str {
        "EagerDistinctPushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        Ok((plan, false))
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false));
        };
        let result = rewrite_eager_distinct(plan, false, stats)?;
        Ok((result.data, result.transformed))
    }
}

fn bare(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column { name, .. } => Some(name.as_str()),
        _ => None,
    }
}

fn total_on_schema(expr: &Expr, schema: &Schema) -> bool {
    let unavailable = expr.any_expr(&mut |node| match node {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => schema
            .resolve_column(*id, qualifier.as_deref(), name)
            .is_none(),
        Expr::OuterColumn { .. }
        | Expr::Aggregate { .. }
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. } => true,
        _ => false,
    });
    !unavailable
        && expr.is_infallible_with(
            Some(schema),
            false,
            &|func| func == goose_ir::ScalarFunc::Coalesce,
            None,
        )
}

fn only_uses_schema(expr: &Expr, schema: &Schema) -> bool {
    let mut has_column = false;
    let invalid = expr.any_expr(&mut |node| match node {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            has_column = true;
            schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_none()
        }
        Expr::OuterColumn { .. }
        | Expr::Aggregate { .. }
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Exists { .. } => true,
        _ => false,
    });
    has_column && !invalid
}

fn plan_has_filter_or_reduction(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(spec) => !spec.filters.is_empty() || spec.limit.is_some(),
        LogicalPlan::Values { .. } => false,
        LogicalPlan::Window {
            partition_limit: Some(_),
            ..
        } => true,
        LogicalPlan::Unnest { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::WithCtes { body: input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Project { input, .. } => plan_has_filter_or_reduction(input),
        LogicalPlan::Union { inputs, .. } => inputs.iter().any(plan_has_filter_or_reduction),
        _ => true,
    }
}

/// An unfiltered dimension may itself be a tree of inner equi-joins after join
/// reordering. Its duplicate matches can still repeat fact rows, which the outer
/// `Aggregate` removes.
fn is_single_table_dimension(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } => return true,
            LogicalPlan::Project { input, .. } => plan = input,
            _ => return false,
        }
    }
}

fn unfiltered_dimension(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            kind: JoinKind::Regular(JoinType::Inner),
            condition,
            ..
        } => {
            let (on, residual) =
                split_join_condition(condition.as_ref(), &left.schema(), &right.schema());
            residual.is_none()
                && !on.is_empty()
                && on
                    .iter()
                    .all(|(l, r)| bare(l).is_some() && bare(r).is_some())
                && unfiltered_dimension(left)
                && unfiltered_dimension(right)
        }
        LogicalPlan::Project { input, .. } => unfiltered_dimension(input),
        _ => !plan_has_filter_or_reduction(plan),
    }
}

fn split_equality_rows(
    filters: &[Expr],
    table: &str,
    stats: &dyn StatisticsProvider,
) -> Option<f64> {
    let [
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        },
    ] = filters
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column { name, .. }, Expr::Literal(v))
        | (Expr::Literal(v), Expr::Column { name, .. }) => stats.equality_rows(table, name, v),
        _ => None,
    }
}

fn scan_rows(
    spec: &TableScanSpec,
    stats: &dyn StatisticsProvider,
    fallback: Option<f64>,
) -> Option<goose_ir::stats::CardinalityEstimate> {
    let matching = split_equality_rows(&spec.filters, &spec.table_name, stats);
    scan_cardinality(spec, &spec.filters, Some(stats), matching, fallback)
        .map(goose_ir::stats::RowEstimate::cardinality)
}

fn filter_input(mut plan: &LogicalPlan) -> (&LogicalPlan, f64) {
    let mut factor = 1.0;
    loop {
        plan = match plan {
            LogicalPlan::Filter { input, predicate } => {
                if !matches!(
                    input.as_ref(),
                    LogicalPlan::TableScan(spec) if spec.filters.contains(predicate)
                ) {
                    factor *= estimate_predicate_selectivity(predicate);
                }
                input
            }
            LogicalPlan::Project { input, .. } => input,
            _ => return (plan, factor),
        };
    }
}

fn base_rows(plan: &LogicalPlan, stats: &dyn StatisticsProvider, fact_only: bool) -> Option<u64> {
    match plan {
        LogicalPlan::TableScan(spec) => stats
            .table_stats(&spec.table_name)?
            .num_rows
            .map(goose_ir::stats::Estimate::costing_value),
        LogicalPlan::Values { rows, .. } => Some(rows.len() as u64),
        LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
            base_rows(input, stats, fact_only)
        }
        LogicalPlan::Join {
            left,
            kind: JoinKind::Regular(JoinType::Inner),
            ..
        } => base_rows(left, stats, fact_only),
        LogicalPlan::Join {
            right,
            kind: JoinKind::Regular(JoinType::RightSemi),
            ..
        } if !fact_only => base_rows(right, stats, fact_only),
        LogicalPlan::Join { left, .. } if !fact_only => base_rows(left, stats, fact_only),
        LogicalPlan::Union { inputs, .. } if !inputs.is_empty() => {
            inputs.iter().try_fold(0u64, |acc, input| {
                Some(acc.saturating_add(base_rows(input, stats, fact_only)?))
            })
        }
        _ if fact_only => None,
        LogicalPlan::WithCtes { body, .. }
        | LogicalPlan::Sort { input: body, .. }
        | LogicalPlan::Limit { input: body, .. }
        | LogicalPlan::Aggregate { input: body, .. }
        | LogicalPlan::Window { input: body, .. }
        | LogicalPlan::Unnest { input: body, .. } => base_rows(body, stats, false),
        _ => None,
    }
}

fn key_ndv(plan: &LogicalPlan, name: &str, stats: &dyn StatisticsProvider) -> Option<u64> {
    match plan {
        LogicalPlan::TableScan(spec) => stats
            .distinct_estimate(&spec.table_name, name)
            .map(goose_ir::stats::Estimate::costing_value)
            .into_iter()
            .chain(spec.filters.iter().filter_map(|e| literal_domain(e, name)))
            .min(),
        LogicalPlan::Project {
            input,
            schema,
            exprs,
        } => key_ndv(input, bare(&exprs[schema.index_of(name)?])?, stats),
        LogicalPlan::Filter { input, predicate } => key_ndv(input, name, stats)
            .into_iter()
            .chain(literal_domain(predicate, name))
            .min(),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            schema,
            ..
        } => {
            let expr = group_exprs.get(schema.index_of(name)?)?;
            key_ndv(input, bare(expr)?, stats)
        }
        LogicalPlan::Join { left, right, .. } => {
            let source = match (left.schema().index_of(name), right.schema().index_of(name)) {
                (Some(_), None) => left,
                (None, Some(_)) => right,
                _ => return None,
            };
            key_ndv(source, name, stats).or_else(|| base_rows(source, stats, true))
        }
        LogicalPlan::Union { inputs, schema } if !inputs.is_empty() => {
            let idx = schema.index_of(name)?;
            inputs.iter().try_fold(0u64, |acc, input| {
                let input_schema = input.schema();
                let field = input_schema.fields.get(idx)?;
                Some(acc.saturating_add(key_ndv(input, &field.name, stats)?))
            })
        }
        _ => None,
    }
}

fn filtered_key_ndv(plan: &LogicalPlan, name: &str, stats: &dyn StatisticsProvider) -> Option<u64> {
    let row_cap = |rows: f64| (rows.is_finite() && rows > 0.0).then(|| rows.ceil() as u64);
    match plan {
        LogicalPlan::TableScan(spec) => {
            let base = stats
                .distinct_estimate(&spec.table_name, name)
                .map(goose_ir::stats::Estimate::costing_value)
                .into_iter()
                .chain(spec.filters.iter().filter_map(|e| literal_domain(e, name)))
                .min();
            let scan_cap = scan_rows(spec, stats, None).and_then(|e| row_cap(e.est_rows));
            match (base, scan_cap) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            }
        }
        LogicalPlan::Project {
            input,
            schema,
            exprs,
        } => filtered_key_ndv(input, bare(&exprs[schema.index_of(name)?])?, stats),
        LogicalPlan::Filter { input, predicate } => {
            let inner = filtered_key_ndv(input, name, stats);
            let lit = literal_domain(predicate, name);
            let rows_cap = match filter_input(plan) {
                (LogicalPlan::TableScan(spec), factor) => {
                    scan_rows(spec, stats, None).and_then(|e| row_cap(e.est_rows * factor))
                }
                _ => {
                    let est = goose_ir::stats::cardinality::estimate_cardinality(plan, Some(stats));
                    row_cap(est.est_rows)
                }
            };
            inner.into_iter().chain(lit).chain(rows_cap).min()
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            schema,
            ..
        } => {
            let expr = group_exprs.get(schema.index_of(name)?)?;
            filtered_key_ndv(input, bare(expr)?, stats)
        }
        LogicalPlan::Join { left, right, .. } => {
            let source = match (left.schema().index_of(name), right.schema().index_of(name)) {
                (Some(_), None) => left,
                (None, Some(_)) => right,
                _ => return None,
            };
            filtered_key_ndv(source, name, stats).or_else(|| base_rows(source, stats, true))
        }
        LogicalPlan::Union { inputs, schema } if !inputs.is_empty() => {
            let idx = schema.index_of(name)?;
            inputs.iter().try_fold(0u64, |acc, input| {
                let input_schema = input.schema();
                let field = input_schema.fields.get(idx)?;
                Some(acc.saturating_add(filtered_key_ndv(input, &field.name, stats)?))
            })
        }
        _ => key_ndv(plan, name, stats),
    }
}

/// Estimates distinct values of `name` for a composite `DISTINCT` key over `plan`:
/// columns coming from a smaller joined dimension side are bounded by that dimension's
/// filtered surviving rows, while columns on the dominant fact spine keep their
/// unfiltered `key_ndv` so fact survival attenuation is never applied twice.
fn distinct_key_ndv(plan: &LogicalPlan, name: &str, stats: &dyn StatisticsProvider) -> Option<u64> {
    match plan {
        LogicalPlan::Project {
            input,
            schema,
            exprs,
        } => distinct_key_ndv(input, bare(&exprs[schema.index_of(name)?])?, stats),
        LogicalPlan::Filter { input, predicate } => distinct_key_ndv(input, name, stats)
            .into_iter()
            .chain(literal_domain(predicate, name))
            .min(),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            schema,
            ..
        } => {
            let expr = group_exprs.get(schema.index_of(name)?)?;
            distinct_key_ndv(input, bare(expr)?, stats)
        }
        LogicalPlan::Join { left, right, .. } => {
            let (source, other) =
                match (left.schema().index_of(name), right.schema().index_of(name)) {
                    (Some(_), None) => (left, right),
                    (None, Some(_)) => (right, left),
                    _ => return None,
                };
            let is_smaller_side = match (
                base_rows(source, stats, false),
                base_rows(other, stats, false),
            ) {
                (Some(s), Some(o)) => s < o,
                _ => false,
            };
            if is_smaller_side {
                filtered_key_ndv(source, name, stats).or_else(|| base_rows(source, stats, true))
            } else {
                distinct_key_ndv(source, name, stats).or_else(|| base_rows(source, stats, true))
            }
        }
        LogicalPlan::Union { inputs, schema } if !inputs.is_empty() => {
            let idx = schema.index_of(name)?;
            inputs.iter().try_fold(0u64, |acc, input| {
                let input_schema = input.schema();
                let field = input_schema.fields.get(idx)?;
                Some(acc.saturating_add(distinct_key_ndv(input, &field.name, stats)?))
            })
        }
        _ => key_ndv(plan, name, stats),
    }
}

fn selectivity(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> f64 {
    let (node, factor) = filter_input(plan);
    let fraction = match node {
        LogicalPlan::TableScan(spec) => {
            let c = scan_rows(spec, stats, Some(DEFAULT_BASE_ROWS))
                .expect("eager distinct provides a scan cardinality fallback");
            (c.est_rows / c.base_rows.max(1.0)).clamp(0.0, 1.0)
        }
        LogicalPlan::Join {
            left,
            right,
            kind: JoinKind::Regular(JoinType::Inner),
            condition,
            ..
        } => {
            let (on, _) = split_join_condition(condition.as_ref(), &left.schema(), &right.schema());
            let flipped = base_rows(right, stats, true).unwrap_or(0)
                > base_rows(left, stats, true).unwrap_or(0);
            let (probe, build) = if flipped {
                (right, left)
            } else {
                (left, right)
            };
            let coverage = on
                .iter()
                .filter_map(|(l, r)| {
                    let (p, b) = if flipped { (r, l) } else { (l, r) };
                    Some(
                        key_ndv(build, bare(b)?, stats)? as f64
                            / key_ndv(probe, bare(p)?, stats)?.max(1) as f64,
                    )
                })
                .reduce(f64::min)
                .unwrap_or(1.0);
            selectivity(probe, stats) * (selectivity(build, stats) * coverage.max(1.0)).min(1.0)
        }
        LogicalPlan::Union { inputs, .. } if !inputs.is_empty() => {
            let mut total = 0.0;
            let mut selected = 0.0;
            for input in inputs {
                let Some(rows) =
                    base_rows(input, stats, true).or_else(|| base_rows(input, stats, false))
                else {
                    return factor;
                };
                let rows = rows as f64;
                total += rows;
                selected += rows * selectivity(input, stats);
            }
            if total > 0.0 {
                (selected / total).clamp(0.0, 1.0)
            } else {
                1.0
            }
        }
        _ => 1.0,
    };
    factor * fraction
}

fn cheaper_distinct(
    rows: f64,
    groups: f64,
    partial_width: usize,
    final_width: usize,
    join_width: usize,
) -> bool {
    let single = (join_width + final_width) as f64;
    let with = rows * partial_width as f64 + groups.min(rows) * (join_width + final_width) as f64;
    with < rows * single
}

fn inline_projection(expr: &Expr, schema: &Schema, exprs: &[Expr]) -> Option<Expr> {
    super::bindings::map_columns(expr, |col_expr| {
        let idx = column_slot(col_expr, schema)?;
        Some(exprs.get(idx)?.clone())
    })
}

fn push_distinct_below_join(
    input: &LogicalPlan,
    groups: &[Expr],
    stats: &dyn StatisticsProvider,
) -> Result<Option<(LogicalPlan, bool)>, IrError> {
    if !matches!(
        input,
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner),
            ..
        } | LogicalPlan::Project { .. }
    ) {
        return Ok(None);
    }
    let input_schema = input.schema();
    let output_groups: Vec<Field> = groups
        .iter()
        .map(|g| g.to_field(&input_schema))
        .collect::<Result<_, _>>()?;
    let mut groups = groups.to_vec();
    let mut current = input;
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = current
    {
        let child_schema = input.schema();
        if !exprs.iter().all(|e| total_on_schema(e, &child_schema)) {
            return Ok(None);
        }
        for expr in &mut groups {
            let Some(inlined) = inline_projection(expr, schema, exprs) else {
                return Ok(None);
            };
            *expr = inlined;
        }
        current = input;
    }
    let LogicalPlan::Join {
        left,
        right,
        kind: JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = current
    else {
        return Ok(None);
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, residual) = split_join_condition(condition.as_ref(), &ls, &rs);
    if residual.is_some() || on.is_empty() {
        return Ok(None);
    }
    let mut join_keys = Vec::with_capacity(on.len());
    for (l, r) in on {
        if l.data_type(&ls)
            .ok()
            .zip(r.data_type(&rs).ok())
            .is_none_or(|(a, b)| a != b)
        {
            return Ok(None);
        }
        let pair = (l, r);
        if !join_keys.contains(&pair) {
            join_keys.push(pair);
        }
    }
    let Some((l, r)) = base_rows(left, stats, true).zip(base_rows(right, stats, true)) else {
        return Ok(None);
    };
    let swapped = r > l;
    let (fact, dim) = if swapped {
        (right, left)
    } else {
        (left, right)
    };
    if !unfiltered_dimension(dim) {
        return Ok(None);
    }
    let fs = fact.schema();
    let ds = dim.schema();
    if fs
        .fields
        .iter()
        .any(|f| ds.index_of_id(f.column_id()).is_some())
    {
        return Ok(None);
    }

    let mut dimension_key = false;
    for g in &groups {
        if only_uses_schema(g, &ds) {
            dimension_key = true;
        } else if !total_on_schema(g, &fs) {
            return Ok(None);
        }
    }
    if !dimension_key {
        return Ok(None);
    }

    let mut keys = Vec::new();
    for (l, r) in &join_keys {
        let e = if swapped { r } else { l };
        if bare(e).is_none() {
            return Ok(None);
        }
        if !keys.contains(e) {
            keys.push(e.clone());
        }
    }

    enum OutputSlot {
        FactKey(usize),
        Expr(Expr),
    }
    let mut output_slots = Vec::with_capacity(groups.len());
    for g in &groups {
        if total_on_schema(g, &fs) {
            let idx = keys.iter().position(|k| k == g).unwrap_or_else(|| {
                keys.push(g.clone());
                keys.len() - 1
            });
            output_slots.push(OutputSlot::FactKey(idx));
        } else {
            output_slots.push(OutputSlot::Expr(g.clone()));
        }
    }

    let fact_props = LogicalProperties::derive(fact);
    if fact_props.unique_keys.unique_on_exprs(&keys, &fs) {
        return Ok(None);
    }

    let mut key_fields = Vec::with_capacity(keys.len());
    let mut seen_ids = HashSet::new();
    for k in &keys {
        let mut field = k.to_field(&fs)?;
        if !field.column_id().is_bound() {
            field = field.with_id(next_column_id());
        }
        if !seen_ids.insert(field.column_id()) || ds.index_of_id(field.column_id()).is_some() {
            return Ok(None);
        }
        key_fields.push(field);
    }

    let fact_rows = (l.max(r) as f64 * selectivity(fact, stats)).max(1.0);
    let composite_distinct = keys.len() >= 2;
    let estimate = {
        let mut key_ndvs = Vec::with_capacity(keys.len());
        for k in &keys {
            let mut columns = HashSet::new();
            k.referenced_columns(&mut columns);
            let ndv = join_keys
                .iter()
                .find(|(l, r)| (if swapped { r } else { l }) == k)
                .and_then(|(l, r)| bare(if swapped { l } else { r }))
                .and_then(|n| key_ndv(dim, n, stats).or_else(|| base_rows(dim, stats, true)));
            let expression_domain = columns.iter().try_fold(1u64, |n, c| {
                let col_ndv = if composite_distinct {
                    distinct_key_ndv(fact, c, stats)?
                } else {
                    key_ndv(fact, c, stats)?
                };
                Some(n.saturating_mul(col_ndv))
            });
            let ndv = expression_domain.or(ndv);
            key_ndvs.push(ndv.map_or(fact_rows, |n| n.max(1) as f64));
        }
        if composite_distinct {
            key_ndvs.sort_by(|a, b| b.total_cmp(a));
            let mut est = 1.0;
            let mut power = 1.0;
            for d in key_ndvs {
                est *= d.powf(power);
                power *= 0.5;
            }
            est
        } else {
            key_ndvs.into_iter().product()
        }
    };
    let full_rows = l.max(r) as f64;
    let estimate = if fact_rows < full_rows && estimate < full_rows {
        -estimate * ((-fact_rows / full_rows).ln_1p() * (full_rows / estimate)).exp_m1()
    } else {
        estimate
    };

    let key_width = |exprs: &[Expr], schema: &Schema| -> Result<usize, IrError> {
        exprs
            .iter()
            .map(|e| Ok(e.data_type(schema)?.nominal_byte_width()))
            .sum()
    };
    let final_width = key_width(&groups, &fs.merge(&ds))?;
    let partial_width = key_width(&keys, &fs)?;
    let join_width: usize = ds
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width())
        .sum();
    let cheaper = cheaper_distinct(fact_rows, estimate, partial_width, final_width, join_width);

    let dim_join_keys: Vec<Expr> = join_keys
        .iter()
        .map(|(l, r)| if swapped { l.clone() } else { r.clone() })
        .collect();
    let cur_dim_non_expanding = LogicalProperties::derive(dim)
        .unique_keys
        .unique_on_exprs(&dim_join_keys, &ds)
        || (dim_join_keys.len() == 1
            && is_single_table_dimension(dim)
            && bare(&dim_join_keys[0]).is_some_and(|col_name| {
                base_rows(dim, stats, false)
                    .zip(key_ndv(dim, col_name, stats))
                    .is_some_and(|(rows, ndv)| {
                        rows > 0 && (rows as f64) <= (ndv.max(1) as f64) * 1.25
                    })
            }));

    let (dedup_fact, inner_non_expanding) = match push_distinct_below_join(fact, &keys, stats)? {
        Some((pushed, inner_ok)) => (pushed, inner_ok),
        None if cheaper => (
            LogicalPlan::Aggregate {
                default_groups: Vec::new(),
                input: fact.clone(),
                group_exprs: keys,
                grouping_sets: Vec::new(),
                aggr_exprs: Vec::new(),
                schema: Schema::new(key_fields),
            },
            true,
        ),
        None => return Ok(None),
    };
    let dim_non_expanding = cur_dim_non_expanding && inner_non_expanding;

    let dedup_schema = dedup_fact.schema();
    let (new_left, new_right) = if swapped {
        (dim.clone(), Box::new(dedup_fact))
    } else {
        (Box::new(dedup_fact), dim.clone())
    };
    let join_schema = new_left.schema().merge(&new_right.schema_ref());
    let new_join = LogicalPlan::Join {
        left: new_left,
        right: new_right,
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(join_keys, None),
        schema: join_schema.clone(),
    };

    let exprs: Vec<Expr> = output_slots
        .into_iter()
        .zip(&output_groups)
        .map(|(slot, _field)| match slot {
            OutputSlot::FactKey(idx) => col_ref(&dedup_schema.fields[idx]),
            OutputSlot::Expr(e) => e,
        })
        .collect();
    let mut fields = Vec::with_capacity(exprs.len());
    for (expr, mut original) in exprs.iter().zip(output_groups) {
        if expr.data_type(&join_schema)? != original.data_type {
            return Ok(None);
        }
        original.nullable = expr.nullable(&join_schema);
        if !original.column_id().is_bound() {
            original = original.with_id(next_column_id());
        }
        fields.push(original);
    }

    Ok(Some((
        LogicalPlan::Project {
            input: Box::new(new_join),
            exprs,
            schema: Schema::new(fields),
        },
        dim_non_expanding,
    )))
}
