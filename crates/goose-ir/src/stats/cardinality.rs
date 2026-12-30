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

use crate::ColumnId;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::split_conjunction;
use crate::stats::CardinalityEstimate;
use crate::stats::Estimate;
use crate::stats::Provenance;
use crate::stats::RowEstimate;
use crate::stats::estimate_predicate_selectivity;
pub const DEFAULT_BASE_ROWS: f64 = 10_000.0;

pub use super::join_risk::JoinEstimate;
pub use super::join_risk::price_join_uncertainty;
pub use super::join_risk::uncertain_join;

/// Marginal key domain through direct projections, or parent-column NDV estimate
/// for single-input-column deterministic expressions (e.g. `DATE_TRUNC('month', d)`).
pub fn key_ndv_expr_with_ctes(
    p: &LogicalPlan,
    expr: &Expr,
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    group_key_domain_with_stats(p, expr, ctes, stats, |t, c| stats.distinct_estimate(t, c))
        .map(super::Estimate::costing_value)
}

/// Propagate NDV evidence through direct column lineage. A literal predicate
/// gives a hard cap even when the source only supplied a statistical interval.
/// Range or non-equality filters decay the source NDV via the Cardenas/Yao model
/// rather than discarding the estimate.
pub fn key_domain(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    base: impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    let origin = expression_origin(p, expr, ctes)?;
    domain_from_origin(&origin, None, &base)
}

fn key_domain_with_stats(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    let origin = expression_origin(p, expr, ctes)?;
    domain_from_origin(&origin, Some(stats), &base)
}

#[stacksafe::stacksafe]
fn group_key_domain_with_stats(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    group_key_domain_with_stats_ref(p, expr, ctes, stats, &base)
}

#[stacksafe::stacksafe]
fn group_key_domain_with_stats_ref(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: &impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    match group_expression_origin(p, expr, ctes) {
        GroupKeyOrigin::Constant => Some(Estimate::Upper {
            limit: 1,
            source: Provenance::Logical,
        }),
        GroupKeyOrigin::Direct(origin) => domain_from_origin(&origin, Some(stats), base),
        GroupKeyOrigin::Derived(origin) => {
            let parent = domain_from_origin(&origin, Some(stats), base)?;
            let point = Estimate::Point {
                value: parent.costing_value().max(1),
                source: parent.source(),
            };
            let Some((limit, source)) = parent.certificate() else {
                return Some(point);
            };
            let nullable = expr.nullable(&p.schema_ref()) || origin.null_padded;
            let limit = limit.saturating_add(u64::from(nullable)).max(1);
            Some(if matches!(parent, Estimate::Capped { .. }) {
                point.restricted_to(limit, source)
            } else {
                Estimate::Upper { limit, source }
            })
        }
        GroupKeyOrigin::Unknown => case_key_domain_with_stats(p, expr, ctes, stats, base),
    }
}

/// Resolves a column reference through unary pass-through nodes, `Project`, `WithCtes`, and
/// `CteRef` to its underlying defining `(plan, expr, ctes)` when it is not a direct scan column.
#[stacksafe::stacksafe]
fn resolve_projected_expr<'a>(
    p: &'a LogicalPlan,
    expr: &'a Expr,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<(&'a LogicalPlan, &'a Expr, HashMap<u64, &'a LogicalPlan>)> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => resolve_projected_col_id(p, *id, qualifier.as_deref(), name, ctes),
        _ => Some((p, expr, ctes.clone())),
    }
}

#[stacksafe::stacksafe]
fn resolve_projected_col_id<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    qualifier: Option<&str>,
    name: &str,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<(&'a LogicalPlan, &'a Expr, HashMap<u64, &'a LogicalPlan>)> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let i = schema.resolve_column(id, qualifier, name)?;
            let inner = exprs.get(i)?;
            resolve_projected_expr(input, inner, ctes)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => {
            resolve_projected_col_id(input, id, qualifier, name, ctes)
        }
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_projected_col_id(body, id, qualifier, name, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let def = scope.remove(cte_id)?;
            let pos = schema.resolve_column(id, qualifier, name)?;
            let def_schema = def.schema_ref();
            let field = def_schema.fields.get(pos)?;
            resolve_projected_col_id(
                def,
                field.column_id(),
                field.qualifier.as_deref(),
                &field.name,
                &scope,
            )
        }
        _ => None,
    }
}

/// The union of `CASE` branch domains provides a bound only when every contribution is
/// certified, independent of how many columns appear in `WHEN` predicates.
/// Each distinct non-null literal contributes 1, an implicit or explicit `NULL`
/// branch contributes at most 1 (for `GROUP BY` NULL-group soundness), and repeated identical
/// branch expressions or source columns are counted once. Fails closed (`None`) if any non-null
/// branch has an unknown domain.
#[stacksafe::stacksafe]
fn case_key_domain_with_stats(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: &impl Fn(&str, &str) -> Option<super::Estimate<u64>>,
) -> Option<super::Estimate<u64>> {
    let (target_plan, target_expr, target_ctes) = resolve_projected_expr(p, expr, ctes)?;
    let Expr::Case {
        when_then,
        else_expr,
        ..
    } = target_expr
    else {
        return None;
    };
    let mut total: u64 = 0;
    let mut point_source = None;
    let mut has_null_branch = else_expr.is_none();
    let mut seen_literals: HashSet<crate::LiteralIdentity> = HashSet::new();
    let mut seen_exprs: Vec<&Expr> = Vec::new();
    let mut col_sums: HashMap<(&str, String), u64> = HashMap::new();
    let branches = when_then
        .iter()
        .map(|(_, then)| then)
        .chain(else_expr.as_deref());
    for branch in branches {
        if let Expr::Literal(val) = branch {
            if val.is_null() {
                has_null_branch = true;
            } else if seen_literals.insert(crate::LiteralIdentity(val.clone())) {
                total = total.saturating_add(1);
            }
            continue;
        }
        if seen_exprs.contains(&branch) {
            continue;
        }
        seen_exprs.push(branch);
        let branch_dom =
            group_key_domain_with_stats_ref(target_plan, branch, &target_ctes, stats, base)?;
        // A capped estimate also costs at its point, which may be below the certified limit.
        if !matches!(branch_dom, Estimate::Exact { .. } | Estimate::Upper { .. }) {
            point_source = Some(branch_dom.source().combine(point_source));
        }
        let branch_ndv = branch_dom.costing_value().max(1);
        if let Some(origin) = expression_origin(target_plan, branch, &target_ctes) {
            has_null_branch |= origin.null_padded;
            let entry = col_sums.entry((origin.table, origin.column)).or_insert(0);
            *entry = entry.saturating_add(branch_ndv);
        } else {
            total = total.saturating_add(branch_ndv);
        }
    }
    for ((table, col), sum) in col_sums {
        let capped = match base(table, &col).and_then(Estimate::upper_bound) {
            Some(limit) => sum.min(limit.max(1)),
            None => sum,
        };
        total = total.saturating_add(capped);
    }
    if has_null_branch {
        total = total.saturating_add(1);
    }
    Some(match point_source {
        Some(source) => Estimate::Point {
            value: total.max(1),
            source,
        },
        None => Estimate::Upper {
            limit: total.max(1),
            source: Provenance::Logical,
        },
    })
}

fn decay_ndv_estimate(
    source: Estimate<u64>,
    total_rows: Option<f64>,
    selected_rows: Option<f64>,
    col_selectivity: f64,
) -> Estimate<u64> {
    let decayed = super::cardenas_distinct_count(
        source.costing_value(),
        total_rows,
        selected_rows,
        Some(col_selectivity),
    );
    match source.upper_bound() {
        Some(limit) => Estimate::Capped {
            point: decayed.min(limit),
            point_source: Provenance::Logical,
            limit,
            limit_source: source.source(),
        },
        None => Estimate::Point {
            value: decayed,
            source: Provenance::Logical,
        },
    }
}

fn domain_from_origin(
    origin: &ColumnOrigin<'_>,
    stats: Option<&dyn StatisticsProvider>,
    base: &impl Fn(&str, &str) -> Option<Estimate<u64>>,
) -> Option<Estimate<u64>> {
    let source = base(origin.table, &origin.column);
    if let Some(cap) = origin.domain {
        let source_kind = Provenance::LiteralDomain;
        return Some(source.map_or(
            Estimate::Upper {
                limit: cap,
                source: source_kind,
            },
            |value| value.restricted_to(cap, source_kind),
        ));
    }
    if origin.filtered || !origin.col_filters.is_empty() {
        let source = source?;
        let (col_sel, total_rows) = origin.filter_selectivity_and_rows(stats);
        let selected_rows = total_rows.map(|n| (n * col_sel).max(1.0));
        return Some(decay_ndv_estimate(
            source,
            total_rows,
            selected_rows,
            col_sel,
        ));
    }
    source
}

/// Storage origin of a direct output column, including passthrough aliases and inner joins.
pub fn source_column<'a>(p: &'a LogicalPlan, expr: &Expr) -> Option<(&'a str, String)> {
    let origin = expression_origin(p, expr, &HashMap::new())?;
    Some((origin.table, origin.column))
}

/// Range of the source key when its values still describe the join input.
pub fn key_range(
    plan: &LogicalPlan,
    key: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
) -> Option<(crate::ScalarValue, crate::ScalarValue)> {
    let origin = expression_origin(plan, key, ctes)?;
    if origin.filtered || origin.null_padded || origin.domain.is_some() {
        return None;
    }
    let column = stats.column_stats(origin.table, &origin.column)?;
    let (lo, hi) = (column.min_value?, column.max_value?);
    if hi.data_type().is_float() && column.nan_count != Some(0) {
        return None;
    }
    lo.sql_partial_cmp(&hi)?.is_le().then_some((lo, hi))
}

/// Grouping can duplicate a key through a join, but only NULL padding can add a
/// value to the source domain. A row estimate or point sketch is not a hard cap.
fn group_bound(
    plan: &LogicalPlan,
    keys: &[Expr],
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    let mut scans = HashMap::<*const TableScanSpec, u64>::new();
    let mut product = 1_u64;
    for key in keys {
        let origin = expression_origin(plan, key, ctes)?;
        let rows = stats.table_stats(origin.table)?.num_rows?.upper_bound()?;
        let limit = rows.checked_add(u64::from(origin.null_padded))?;
        if let Some(scan) = origin.tuple_scan {
            // Direct columns from the same scan occurrence form at most one
            // tuple per input row. Separate occurrences in a self join can mix.
            let entry = scans.entry(std::ptr::from_ref(scan)).or_default();
            *entry = (*entry).max(limit);
        } else {
            product = product.checked_mul(limit)?;
        }
    }
    scans.values().try_fold(product, |p, n| p.checked_mul(*n))
}

/// An upper bound on the number of distinct complete output tuples, derived
/// from the source occurrences of their projected columns.
pub fn distinct_tuple_bound(plan: &LogicalPlan, stats: &dyn StatisticsProvider) -> Option<u64> {
    let keys = plan
        .schema_ref()
        .fields
        .iter()
        .map(crate::col_ref)
        .collect::<Vec<_>>();
    group_bound(plan, &keys, stats, &HashMap::new())
}

enum SingleColumnExpr<'a> {
    Constant,
    Direct(&'a Expr),
    Derived(&'a Expr),
    Other,
}

fn classify_single_column_expr(expr: &Expr) -> SingleColumnExpr<'_> {
    if matches!(expr, Expr::Column { .. }) {
        return SingleColumnExpr::Direct(expr);
    }
    if !expr.is_deterministic_scalar() {
        return SingleColumnExpr::Other;
    }
    let mut found: Option<&Expr> = None;
    let mut multiple = false;
    expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            match found {
                None => found = Some(node),
                Some(Expr::Column {
                    id: prev_id,
                    qualifier: prev_q,
                    name: prev_name,
                    ..
                }) if prev_id == id && prev_q == qualifier && prev_name == name => {}
                _ => {
                    multiple = true;
                    return true;
                }
            }
        }
        false
    });
    if multiple {
        SingleColumnExpr::Other
    } else if let Some(col) = found {
        SingleColumnExpr::Derived(col)
    } else {
        SingleColumnExpr::Constant
    }
}

enum GroupKeyOrigin<'a> {
    Constant,
    Direct(ColumnOrigin<'a>),
    Derived(ColumnOrigin<'a>),
    Unknown,
}

#[stacksafe::stacksafe]
fn group_expression_origin<'a>(
    p: &'a LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> GroupKeyOrigin<'a> {
    match classify_single_column_expr(expr) {
        SingleColumnExpr::Constant => GroupKeyOrigin::Constant,
        SingleColumnExpr::Direct(col) => {
            if let Some(origin) = expression_origin(p, col, ctes) {
                return GroupKeyOrigin::Direct(origin);
            }
            // Trace through Projections that produce a single-column deterministic expression
            // (e.g. `SELECT DATE_TRUNC('month', d) AS m ... GROUP BY m`).
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = col
            else {
                return GroupKeyOrigin::Unknown;
            };
            resolve_group_column_origin(p, *id, qualifier.as_deref(), name, ctes)
        }
        SingleColumnExpr::Derived(col) => match group_expression_origin(p, col, ctes) {
            GroupKeyOrigin::Constant => GroupKeyOrigin::Constant,
            GroupKeyOrigin::Direct(origin) | GroupKeyOrigin::Derived(origin) => {
                GroupKeyOrigin::Derived(origin)
            }
            GroupKeyOrigin::Unknown => GroupKeyOrigin::Unknown,
        },
        SingleColumnExpr::Other => GroupKeyOrigin::Unknown,
    }
}

#[stacksafe::stacksafe]
fn resolve_group_column_origin<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    qualifier: Option<&str>,
    name: &str,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> GroupKeyOrigin<'a> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let Some(i) = schema.resolve_column(id, qualifier, name) else {
                return GroupKeyOrigin::Unknown;
            };
            let Some(expr) = exprs.get(i) else {
                return GroupKeyOrigin::Unknown;
            };
            group_expression_origin(input, expr, ctes)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => {
            resolve_group_column_origin(input, id, qualifier, name, ctes)
        }
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_group_column_origin(body, id, qualifier, name, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let Some(def) = scope.remove(cte_id) else {
                return GroupKeyOrigin::Unknown;
            };
            let Some(pos) = schema.resolve_column(id, qualifier, name) else {
                return GroupKeyOrigin::Unknown;
            };
            let def_schema = def.schema_ref();
            let Some(field) = def_schema.fields.get(pos) else {
                return GroupKeyOrigin::Unknown;
            };
            resolve_group_column_origin(
                def,
                field.column_id(),
                field.qualifier.as_deref(),
                &field.name,
                &scope,
            )
        }
        _ => resolve_column_origin(p, id, qualifier, name, ctes)
            .map_or(GroupKeyOrigin::Unknown, GroupKeyOrigin::Direct),
    }
}

fn expression_origin<'a>(
    p: &'a LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    else {
        return None;
    };
    resolve_column_origin(p, *id, qualifier.as_deref(), name, ctes)
}

struct ColumnOrigin<'a> {
    tuple_scan: Option<&'a TableScanSpec>,
    table: &'a str,
    column: String,
    null_padded: bool,
    filtered: bool,
    domain: Option<u64>,
    col_filters: Vec<(Expr, crate::Schema)>,
}

impl ColumnOrigin<'_> {
    fn filter_selectivity_and_rows(
        &self,
        stats: Option<&dyn StatisticsProvider>,
    ) -> (f64, Option<f64>) {
        let total_rows = stats
            .and_then(|s| s.table_stats(self.table))
            .and_then(|t| t.num_rows)
            .map(|n| n.costing_value() as f64);
        if self.col_filters.is_empty() {
            return (1.0, total_rows);
        }
        if let Some(stats) = stats
            && let Some(col_stats) = stats.column_stats(self.table, &self.column)
        {
            let rows = total_rows.unwrap_or(DEFAULT_BASE_ROWS);
            let mut combined: Option<(crate::Field, crate::domain::ProvenDomain)> = None;
            let mut fallback_rates = Vec::new();
            for (pred, schema) in &self.col_filters {
                if let Some((idx, dom)) = crate::domain::ProvenDomain::from_predicate(pred, schema)
                {
                    let field = schema.field(idx);
                    match &mut combined {
                        Some((_, acc)) if acc.data_type() == dom.data_type() => {
                            *acc = crate::properties::widen_domain(
                                acc.intersect(&dom),
                                crate::properties::MAX_DOMAIN_RANGES,
                            );
                        }
                        None => {
                            combined = Some((
                                field.clone(),
                                crate::properties::widen_domain(
                                    dom,
                                    crate::properties::MAX_DOMAIN_RANGES,
                                ),
                            ));
                        }
                        _ => fallback_rates.push(estimate_predicate_selectivity(pred)),
                    }
                } else {
                    fallback_rates.push(estimate_predicate_selectivity(pred));
                }
            }
            if let Some((field, dom)) = combined {
                let dist =
                    super::range_selectivity::ColumnDistribution::new(col_stats, rows, &field);
                let mut dist_rates = Vec::new();
                if dist.supports(&dom) {
                    let (rate, _) = dist.selectivity(&dom, |v| {
                        (rows > 0.0).then_some(())?;
                        Some(stats.equality_rows(self.table, &self.column, v)? / rows)
                    });
                    dist_rates.push(rate);
                } else {
                    for (pred, s) in &self.col_filters {
                        if crate::domain::ProvenDomain::from_predicate(pred, s).is_some() {
                            dist_rates.push(estimate_predicate_selectivity(pred));
                        }
                    }
                }
                dist_rates.extend(fallback_rates);
                let sel =
                    super::combine_conjunctive_selectivities(&mut dist_rates).clamp(1e-6, 1.0);
                return (sel, total_rows);
            }
        }
        let mut sels: Vec<f64> = self
            .col_filters
            .iter()
            .map(|(pred, _)| estimate_predicate_selectivity(pred))
            .collect();
        (
            super::combine_conjunctive_selectivities(&mut sels).clamp(1e-6, 1.0),
            total_rows,
        )
    }

    fn decayed_column_stats(
        &self,
        mut column: super::ColumnStatistics,
        rows: f64,
        stats: &dyn StatisticsProvider,
    ) -> (super::ColumnStatistics, f64) {
        let (sel, total_rows) = self.filter_selectivity_and_rows(Some(stats));
        let surviving = (rows * sel).max(1.0);
        if let Some(ndv) = column.distinct_count {
            column.distinct_count = Some(decay_ndv_estimate(
                ndv,
                total_rows.or(Some(rows)),
                Some(surviving),
                sel,
            ));
        }
        // Tighten column min/max bounds and null_count when lower filters directly bound it.
        for (pred, schema) in &self.col_filters {
            if let Some((_, dom)) = crate::domain::ProvenDomain::from_predicate(pred, schema) {
                if !dom.may_be_null() {
                    column.null_count = Some(0);
                }
                if let (Some(first), Some(last)) = (dom.ranges().first(), dom.ranges().last()) {
                    if let Some(lo) = first.start().value()
                        && column.min_value.as_ref().is_none_or(|cur| {
                            lo.data_type() == cur.data_type()
                                && lo
                                    .sql_partial_cmp(cur)
                                    .is_some_and(std::cmp::Ordering::is_gt)
                        })
                    {
                        column.min_value = Some(lo.clone());
                    }
                    if let Some(hi) = last.end().value()
                        && column.max_value.as_ref().is_none_or(|cur| {
                            hi.data_type() == cur.data_type()
                                && hi
                                    .sql_partial_cmp(cur)
                                    .is_some_and(std::cmp::Ordering::is_lt)
                        })
                    {
                        column.max_value = Some(hi.clone());
                    }
                }
            }
        }
        (column, surviving)
    }
}

#[stacksafe::stacksafe]
fn resolve_column_origin<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    qualifier: Option<&str>,
    name: &str,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    match p {
        LogicalPlan::TableScan(spec) => {
            let proj = spec.projected_schema();
            let resolved_idx = proj.resolve_column(id, qualifier, name);
            let col_name = resolved_idx
                .map(|i| proj.field(i).name.as_str())
                .unwrap_or(name);
            let target_id = resolved_idx.map(|i| proj.field(i).column_id());
            let mut col_filters = Vec::new();
            for f in &spec.filters {
                for conjunct in split_conjunction(f.clone()) {
                    let mut refs = HashSet::new();
                    conjunct.referenced_ids_in(&spec.schema, &mut refs);
                    let mut names = HashSet::new();
                    conjunct.referenced_columns(&mut names);
                    if target_id.is_some_and(|tid| tid.is_bound() && refs.contains(&tid))
                        || names.contains(col_name)
                    {
                        col_filters.push((conjunct, spec.schema.clone()));
                    }
                }
            }
            let domain = spec
                .filters
                .iter()
                .filter_map(|f| super::literal_domain(f, col_name))
                .min();
            Some(ColumnOrigin {
                tuple_scan: Some(spec),
                table: &spec.table_name,
                column: col_name.to_owned(),
                null_padded: false,
                filtered: !col_filters.is_empty(),
                domain,
                col_filters,
            })
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let i = schema.resolve_column(id, qualifier, name)?;
            expression_origin(input, exprs.get(i)?, ctes)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            schema,
            default_groups,
            ..
        } if default_groups.is_empty() => {
            let i = schema.resolve_column(id, qualifier, name)?;
            let mut origin = expression_origin(input, group_exprs.get(i)?, ctes)?;
            if !grouping_sets.is_empty() {
                // Grouping sets can independently null individual keys of the same tuple.
                origin.tuple_scan = None;
            }
            origin.null_padded = true; // Grouping changes the column's frequency distribution.
            Some(origin)
        }
        LogicalPlan::Unnest { input, .. } => {
            // Appended element and ordinality columns have no base-table domain.
            let pos = p.schema_ref().resolve_column(id, qualifier, name)?;
            join_column_origin(input, pos, false, ctes)
        }
        LogicalPlan::Limit { input, .. } | LogicalPlan::Sort { input, .. } => {
            let i = input.schema().resolve_column(id, qualifier, name)?;
            join_column_origin(input, i, !matches!(p, LogicalPlan::Sort { .. }), ctes)
        }
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            let key = schema
                .field(schema.resolve_column(id, qualifier, name)?)
                .column_id();
            let mut referenced = HashSet::new();
            predicate.referenced_ids_in(&schema, &mut referenced);
            let mut origin = resolve_column_origin(input, id, qualifier, name, ctes)?;
            if referenced.contains(&key) {
                origin.filtered = true;
                for conjunct in split_conjunction(predicate.clone()) {
                    let mut refs = HashSet::new();
                    conjunct.referenced_ids_in(&schema, &mut refs);
                    if refs.contains(&key) {
                        origin.col_filters.push((conjunct, schema.as_ref().clone()));
                    }
                }
                origin.domain = origin
                    .domain
                    .into_iter()
                    .chain(super::literal_domain(predicate, name))
                    .min();
            }
            Some(origin)
        }
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_column_origin(body, id, qualifier, name, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let def = scope.remove(cte_id)?;
            let pos = schema.resolve_column(id, qualifier, name)?;
            let def_schema = def.schema_ref();
            let field = def_schema.fields.get(pos)?;
            let mut origin = resolve_column_origin(
                def,
                field.column_id(),
                field.qualifier.as_deref(),
                &field.name,
                &scope,
            )?;
            // Multiple references can read independent rows of the same CTE.
            origin.tuple_scan = None;
            Some(origin)
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            schema,
            ..
        } => {
            let join_type = kind.schema_join_type();
            let pos = schema.resolve_column(id, qualifier, name)?;
            let left_len = left.schema_ref().len();
            let (input, pos, padded) = if join_type == JoinType::RightSemi {
                (right, pos, false)
            } else if pos < left_len {
                (
                    left,
                    pos,
                    matches!(join_type, JoinType::Right | JoinType::Full),
                )
            } else {
                if !matches!(
                    join_type,
                    JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::Full
                        | JoinType::Cross
                ) {
                    return None;
                }
                (
                    right,
                    pos - left_len,
                    matches!(join_type, JoinType::Left | JoinType::Full),
                )
            };
            join_column_origin(input, pos, padded, ctes)
        }
        _ => None,
    }
}

fn join_column_origin<'a>(
    input: &'a LogicalPlan,
    index: usize,
    null_padded: bool,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    let schema = input.schema_ref();
    let field = schema.fields.get(index)?;
    let mut origin = resolve_column_origin(
        input,
        field.column_id(),
        field.qualifier.as_deref(),
        &field.name,
        ctes,
    )?;
    origin.null_padded |= null_padded;
    Some(origin)
}

// If a filtered unique dimension spans a much larger domain than the foreign
// key, its row selectivity understates a filter concentrated on active keys.
// Interpolate between uniform and full overlap; bound by surviving fact rows.
pub fn foreign_key_overlap(
    fe: CardinalityEstimate,
    de: CardinalityEstimate,
    child_ndv: u64,
    parent_ndv: u64,
    uniform: f64,
) -> Option<f64> {
    if de.est_rows >= de.base_rows || fe.base_rows <= de.base_rows {
        return None;
    }
    let parent = parent_ndv as f64;
    let child = child_ndv.max(1) as f64;
    if parent < de.base_rows * 0.95 || child >= parent {
        return None;
    }
    let overlap = (fe.est_rows * (de.est_rows / child).min(1.0)).max(uniform);
    Some((uniform * overlap).sqrt().min(fe.est_rows).max(1.0))
}

pub fn estimate_cardinality(
    plan: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
) -> CardinalityEstimate {
    estimate_with_ctes(plan, stats, &HashMap::new()).cardinality()
}

pub fn estimate_cardinality_with_ctes<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, CardinalityEstimate>,
    cte_plan: impl Fn(u64) -> Option<&'a LogicalPlan>,
) -> CardinalityEstimate {
    let estimates = ctes
        .iter()
        .map(|(&id, &rows)| (id, RowEstimate::modeled(rows, Provenance::Logical)))
        .collect();
    estimate_with_evidence(plan, stats, &estimates, cte_plan).cardinality()
}

pub fn estimate_with_evidence<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, RowEstimate>,
    cte_plan: impl Fn(u64) -> Option<&'a LogicalPlan>,
) -> RowEstimate {
    let estimates = ctes
        .iter()
        .map(|(&id, &rows)| (id, (rows, cte_plan(id))))
        .collect();
    estimate_with_ctes(plan, stats, &estimates)
}

fn estimate_scan(
    spec: &TableScanSpec,
    filters: &[Expr],
    stats: Option<&dyn StatisticsProvider>,
) -> RowEstimate {
    let mut estimate = super::scan_cardinality(spec, filters, stats, None, Some(DEFAULT_BASE_ROWS))
        .expect("optimizer provides a default scan cardinality");
    for value in [&mut estimate.base, &mut estimate.output] {
        if value.costing_value() < 1. {
            *value = Estimate::Point {
                value: 1.,
                source: Provenance::DefaultFloor,
            };
        }
    }
    estimate
}

/// Consecutive logical filters can describe the same range or enumeration.
pub fn filter_chain<'a>(input: &'a LogicalPlan, predicate: &Expr) -> (&'a LogicalPlan, Vec<Expr>) {
    let mut node = input;
    let mut filters = vec![predicate.clone()];
    while let LogicalPlan::Filter { input, predicate } = node {
        filters.push(predicate.clone());
        node = input;
    }
    (node, filters)
}

/// Selectivity of a filter chain above a non-scan node using resolved column
/// statistics. Returns `(fraction, used_default)` when statistics apply.
pub fn resolved_filter_selectivity(
    cur: &LogicalPlan,
    filters: &[Expr],
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<(f64, bool)> {
    resolved_filter_evidence(cur, filters, stats, ctes).map(|(f, p)| (f, p.uses_default()))
}

fn resolved_filter_evidence(
    cur: &LogicalPlan,
    filters: &[Expr],
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<(f64, Provenance)> {
    let used_default = std::cell::Cell::new(false);
    let (sel, source) = super::range_selectivity::conjunction_fraction(
        filters,
        &cur.schema(),
        &|field| {
            let origin = resolve_column_origin(
                cur,
                field.column_id(),
                field.qualifier.as_deref(),
                &field.name,
                ctes,
            )?;
            // Base-table NULL counts cannot describe rows added by outer joins.
            if origin.null_padded {
                return None;
            }
            let column = stats.column_stats(origin.table, &origin.column)?;
            let rows = stats
                .table_stats(origin.table)
                .and_then(|t| t.num_rows)
                .map_or_else(
                    || {
                        used_default.set(true);
                        DEFAULT_BASE_ROWS
                    },
                    |n| {
                        used_default.set(used_default.get() || n.source().uses_default());
                        n.costing_value() as f64
                    },
                );
            if origin.filtered || !origin.col_filters.is_empty() {
                let (decayed_col, surviving_rows) =
                    origin.decayed_column_stats(column, rows, stats);
                Some((decayed_col, surviving_rows))
            } else {
                Some((column, rows))
            }
        },
        &|_, _| None,
        |e| {
            (
                estimate_predicate_selectivity(e),
                Provenance::PredicateDefault,
            )
        },
    )?;
    Some((
        sel,
        if used_default.get() {
            Provenance::MixedDefault
        } else {
            source
        },
    ))
}

/// Estimates grouped output rows from key domains.
pub fn grouped_rows(keys: &[Expr], rows: f64, ndv: impl FnMut(&Expr) -> Option<u64>) -> f64 {
    if keys.is_empty() {
        return 1.0;
    }
    super::estimate_group_count(rows, &keys.iter().map(ndv).collect::<Vec<_>>())
}

/// Exact cardinality of literal inputs.
pub fn literal_rows(plan: &LogicalPlan) -> CardinalityEstimate {
    let rows = match plan {
        LogicalPlan::Values { rows, .. } => rows.len() as f64,
        _ => unreachable!("literal cardinality requires values"),
    };
    CardinalityEstimate {
        est_rows: rows,
        base_rows: rows,
    }
}

/// LIMIT caps the surviving input after any OFFSET.
pub fn limited_rows(rows: f64, skip: usize, fetch: Option<usize>) -> f64 {
    (rows - skip as f64)
        .max(0.0)
        .min(fetch.map_or(f64::INFINITY, |n| n as f64))
}

/// Derive a unary operator's rows from its input estimate. Projecting a new
/// schema changes its retained bytes independently of this calculation.
pub fn unary_rows(
    plan: &LogicalPlan,
    input_rows: f64,
    mut ndv: impl FnMut(&Expr) -> Option<u64>,
) -> f64 {
    match plan {
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            ..
        } => {
            if grouping_sets.is_empty() {
                grouped_rows(group_exprs, input_rows, ndv)
            } else {
                let mut total = 0.0_f64;
                for set in grouping_sets {
                    let set_exprs: Vec<_> = set
                        .keys
                        .iter()
                        .filter_map(|&idx| group_exprs.get(idx).cloned())
                        .collect();
                    total += grouped_rows(&set_exprs, input_rows, &mut ndv);
                }
                total
            }
        }
        LogicalPlan::Unnest { .. } => input_rows * crate::plan::DEFAULT_UNNEST_FANOUT,
        LogicalPlan::Limit { skip, fetch, .. } => limited_rows(input_rows, *skip, *fetch),
        LogicalPlan::Window {
            window_exprs,
            partition_limit: Some(limit),
            ..
        } => {
            let partition_by = window_exprs
                .first()
                .map_or(&[][..], |w| w.partition_by.as_slice());
            let partitions = grouped_rows(partition_by, input_rows, ndv);
            input_rows.min(partitions * (*limit as f64))
        }
        LogicalPlan::Project { .. }
        | LogicalPlan::Window {
            partition_limit: None,
            ..
        }
        | LogicalPlan::Sort { .. } => input_rows,
        _ => unreachable!("operator with an independently estimated cardinality"),
    }
}

/// Maximum output domain used for movement sizing before applying an optional
/// overlap prior to estimate the output of EXCEPT or INTERSECT.
pub fn set_bound(
    op: Option<crate::SetOp>,
    mut inputs: impl Iterator<Item = CardinalityEstimate>,
) -> CardinalityEstimate {
    let zero = CardinalityEstimate {
        est_rows: 0.,
        base_rows: 0.,
    };
    let first = inputs.next().unwrap_or(zero);
    match op {
        Some(crate::SetOp::Except) => first,
        Some(crate::SetOp::Intersect) => inputs.fold(first, |a, b| CardinalityEstimate {
            est_rows: a.est_rows.min(b.est_rows),
            base_rows: a.base_rows.min(b.base_rows),
        }),
        None => inputs.fold(first, |a, b| CardinalityEstimate {
            est_rows: a.est_rows + b.est_rows,
            base_rows: a.base_rows + b.base_rows,
        }),
    }
}

fn join_rows(
    plan: &LogicalPlan,
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    ndv: impl FnMut(&LogicalPlan, &Expr) -> Option<u64>,
) -> CardinalityEstimate {
    join_rows_with_split(plan, left_rows, right_rows, ndv, |cond, left, right| {
        crate::plan::split_join_condition(cond, &left.schema_ref(), &right.schema_ref())
    })
}

pub fn join_rows_with_split(
    plan: &LogicalPlan,
    left_rows: CardinalityEstimate,
    right_rows: CardinalityEstimate,
    mut ndv: impl FnMut(&LogicalPlan, &Expr) -> Option<u64>,
    split: impl FnOnce(Option<&Expr>, &LogicalPlan, &LogicalPlan) -> (Vec<(Expr, Expr)>, Option<Expr>),
) -> CardinalityEstimate {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => match kind {
            crate::JoinKind::Regular(join_type) => {
                let (on, filter) = split(condition.as_ref(), left, right);
                let keys: Vec<_> = on
                    .iter()
                    .map(|(lk, rk)| (ndv(left, lk), ndv(right, rk)))
                    .collect();
                let (correlated, independent) = if *join_type == JoinType::Inner {
                    split_independent_keys(left, right, &on, &keys)
                } else {
                    (keys, 1.)
                };
                let mut rows = super::estimate_join_cardinality_with_ndvs(
                    left_rows,
                    right_rows,
                    *join_type,
                    correlated.len(),
                    &correlated,
                    filter.as_ref(),
                );
                if independent < 1. {
                    rows.est_rows = (rows.est_rows * independent).max(1.);
                }
                rows
            }
            crate::JoinKind::MarkIn(_) => left_rows,
            crate::JoinKind::Asof(asof) => CardinalityEstimate {
                est_rows: if asof.join_type == crate::AsofJoinType::Inner
                    && right_rows.est_rows == 0.0
                {
                    0.0
                } else {
                    left_rows.est_rows
                },
                ..left_rows
            },
        },
        _ => unreachable!("join row estimate requires a join"),
    }
}
type KeyNdvs = (Option<u64>, Option<u64>);

/// Columns of one key can be correlated only when a single relation on each
/// side can supply them, as in a composite key reference. Keys reaching distinct
/// relations are separate predicates. Returns the keys of the group with the
/// widest domain and the selectivity of every other group.
fn split_independent_keys(
    left: &LogicalPlan,
    right: &LogicalPlan,
    on: &[(Expr, Expr)],
    ndvs: &[KeyNdvs],
) -> (Vec<KeyNdvs>, f64) {
    let unchanged = || (ndvs.to_vec(), 1.);
    if on.len() < 2 || ndvs.iter().any(|(a, b)| a.is_none() || b.is_none()) {
        return unchanged();
    }
    let (Some(l), Some(r)) = (
        key_relations(left, on.iter().map(|(l, _)| l)),
        key_relations(right, on.iter().map(|(_, r)| r)),
    ) else {
        return unchanged();
    };
    let mut group: Vec<usize> = (0..on.len()).collect();
    for i in 0..on.len() {
        for j in 0..i {
            if !l[i].is_disjoint(&l[j]) && !r[i].is_disjoint(&r[j]) {
                let (from, to) = (group[i], group[j]);
                for g in &mut group {
                    if *g == from {
                        *g = to;
                    }
                }
            }
        }
    }
    let domain = |i: usize| ndvs[i].0.max(ndvs[i].1).unwrap_or(1).max(1);
    let Some(widest) = (0..on.len()).max_by_key(|&i| domain(i)) else {
        return unchanged();
    };
    let mut others = std::collections::BTreeMap::<usize, u64>::new();
    for i in (0..on.len()).filter(|&i| group[i] != group[widest]) {
        let entry = others.entry(group[i]).or_default();
        *entry = (*entry).max(domain(i));
    }
    let kept = (0..on.len())
        .filter(|&i| group[i] == group[widest])
        .map(|i| ndvs[i])
        .collect();
    (kept, others.values().map(|&d| 1. / d as f64).product())
}

/// The scans that can supply each key column, following inner-join equalities
/// below `plan`. `None` when a key is not a traceable column.
fn key_relations<'a, 'e>(
    plan: &'a LogicalPlan,
    keys: impl Iterator<Item = &'e Expr>,
) -> Option<Vec<HashSet<*const TableScanSpec>>> {
    let mut equalities = Vec::new();
    collect_inner_equalities(plan, &mut equalities);
    let ctes = HashMap::new();
    keys.map(|key| {
        let Expr::Column { id, .. } = key else {
            return None;
        };
        let scan = expression_origin(plan, key, &ctes)?.tuple_scan?;
        let mut scans = HashSet::from([std::ptr::from_ref(scan)]);
        let mut columns = HashSet::from([*id]);
        loop {
            let before = columns.len();
            for (input, a, b) in &equalities {
                for (from, to) in [(a, b), (b, a)] {
                    let (Expr::Column { id: f, .. }, Expr::Column { id: t, .. }) = (from, to)
                    else {
                        continue;
                    };
                    if f.is_bound() && columns.contains(f) && columns.insert(*t) {
                        let origin = expression_origin(input, to, &ctes);
                        if let Some(scan) = origin.and_then(|o| o.tuple_scan) {
                            scans.insert(std::ptr::from_ref(scan));
                        }
                    }
                }
            }
            if columns.len() == before {
                return Some(scans);
            }
        }
    })
    .collect()
}

#[stacksafe::stacksafe]
fn collect_inner_equalities<'a>(
    plan: &'a LogicalPlan,
    out: &mut Vec<(&'a LogicalPlan, Expr, Expr)>,
) {
    if let LogicalPlan::Join {
        left,
        right,
        kind: crate::JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = plan
    {
        let (on, _) = crate::plan::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        for (a, b) in on {
            // Each equality is resolved against the join that states it.
            out.push((plan, a, b));
        }
    }
    for child in plan.children() {
        collect_inner_equalities(child, out);
    }
}

pub(crate) type CteEstimates<'a> = HashMap<u64, (RowEstimate, Option<&'a LogicalPlan>)>;

fn cte_definitions<'a>(ctes: &CteEstimates<'a>) -> HashMap<u64, &'a LogicalPlan> {
    ctes.iter()
        .filter_map(|(&id, (_, plan))| plan.map(|plan| (id, plan)))
        .collect()
}

#[stacksafe::stacksafe]
fn estimate_with_ctes<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &CteEstimates<'a>,
) -> RowEstimate {
    estimate_node(plan, stats, ctes, &mut |child, scope| {
        estimate_with_ctes(child, stats, scope)
    })
}

/// Estimate every logical boundary once, retaining the scope of materialized CTEs.
/// Keys refer to nodes in the supplied tree and are used only during profile setup.
pub struct LogicalCardinalities<'a> {
    rows: HashMap<*const LogicalPlan, RowEstimate>,
    tree: std::marker::PhantomData<&'a LogicalPlan>,
}

impl LogicalCardinalities<'_> {
    pub fn get(&self, node: &LogicalPlan) -> Option<RowEstimate> {
        self.rows.get(&std::ptr::from_ref(node)).copied()
    }
}

pub fn profile_cardinalities<'a>(
    plan: &'a LogicalPlan,
    stats: &dyn StatisticsProvider,
) -> LogicalCardinalities<'a> {
    #[stacksafe::stacksafe]
    fn visit<'a>(
        plan: &'a LogicalPlan,
        stats: &dyn StatisticsProvider,
        ctes: &CteEstimates<'a>,
        rows: &mut HashMap<*const LogicalPlan, RowEstimate>,
    ) -> RowEstimate {
        let key = std::ptr::from_ref(plan);
        if let Some(&known) = rows.get(&key) {
            return known;
        }
        let est = estimate_node(plan, Some(stats), ctes, &mut |child, scope| {
            visit(child, stats, scope, rows)
        });
        rows.insert(key, est);
        // Folded filters and sinks can get costed without visiting their input.
        for child in plan.children() {
            if !rows.contains_key(&std::ptr::from_ref(child)) {
                visit(child, stats, ctes, rows);
            }
        }
        est
    }
    let mut rows = HashMap::new();
    visit(plan, stats, &HashMap::new(), &mut rows);
    LogicalCardinalities {
        rows,
        tree: std::marker::PhantomData,
    }
}

pub(crate) fn estimate_node_with<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &CteEstimates<'a>,
    assess: &mut impl FnMut(&'a LogicalPlan, &CteEstimates<'a>) -> RowEstimate,
) -> RowEstimate {
    estimate_node(plan, stats, ctes, assess)
}

fn estimate_node<'a>(
    plan: &'a LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &CteEstimates<'a>,
    assess: &mut impl FnMut(&'a LogicalPlan, &CteEstimates<'a>) -> RowEstimate,
) -> RowEstimate {
    let definitions = std::cell::OnceCell::new();
    let mut ndv_source = None;
    let mut ndv = |input: &LogicalPlan, key: &Expr, allow_derived: bool| {
        let domain = stats.and_then(|s| {
            let defs = definitions.get_or_init(|| cte_definitions(ctes));
            if allow_derived {
                group_key_domain_with_stats(input, key, defs, s, |t, c| s.distinct_estimate(t, c))
            } else {
                key_domain_with_stats(input, key, defs, s, |t, c| s.distinct_estimate(t, c))
            }
        });
        let source = match domain {
            None | Some(Estimate::Upper { .. }) => Provenance::MixedDefault,
            Some(value) => value.source(),
        };
        ndv_source = Some(source.combine(ndv_source));
        domain.map(Estimate::costing_value)
    };
    let mut used_default = false;
    let mut child_estimate = |p: &'a LogicalPlan, scope: &CteEstimates<'a>| {
        let child = assess(p, scope);
        used_default |= child.uses_default();
        child.cardinality()
    };
    let rows = match plan {
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                let est = assess(&def.plan, &scoped);
                scoped.insert(def.id, (est, Some(&def.plan)));
            }
            return assess(body, &scoped);
        }
        LogicalPlan::CteRef { id, .. } => {
            return ctes.get(id).map_or_else(
                || {
                    RowEstimate::modeled(
                        CardinalityEstimate {
                            est_rows: DEFAULT_BASE_ROWS,
                            base_rows: DEFAULT_BASE_ROWS,
                        },
                        Provenance::DefaultBase,
                    )
                },
                |(est, _)| *est,
            );
        }
        LogicalPlan::TableScan(spec) => return estimate_scan(spec, &spec.filters, stats),
        LogicalPlan::Values { .. } => {
            let rows = Estimate::Exact {
                value: literal_rows(plan).est_rows,
                source: Provenance::Logical,
            };
            return RowEstimate {
                base: rows,
                output: rows,
            };
        }
        LogicalPlan::Filter { input, predicate } => {
            if let Some(stats) = stats {
                let (cur, mut filters) = filter_chain(input, predicate);
                if let LogicalPlan::TableScan(spec) = cur {
                    filters.extend_from_slice(&spec.filters);
                    return estimate_scan(spec, &filters, Some(stats));
                } else if let Some((sel, source)) =
                    resolved_filter_evidence(cur, &filters, stats, &cte_definitions(ctes))
                {
                    let child = assess(cur, ctes);
                    return RowEstimate {
                        base: child.base,
                        output: Estimate::Point {
                            value: (child.output.costing_value() * sel).max(1.0),
                            source: if child.uses_default() {
                                Provenance::MixedDefault
                            } else {
                                source
                            },
                        },
                    };
                }
            }
            let child = assess(input, ctes);
            let sel = match input.as_ref() {
                LogicalPlan::TableScan(spec) => {
                    let mut sels: Vec<f64> = split_conjunction(predicate.clone())
                        .iter()
                        .filter(|c| !spec.filters.contains(c))
                        .map(estimate_predicate_selectivity)
                        .collect();
                    super::combine_conjunctive_selectivities(&mut sels)
                }
                _ => estimate_predicate_selectivity(predicate),
            }
            .clamp(1e-5, 1.0);
            return RowEstimate {
                base: child.base,
                output: Estimate::Point {
                    value: (child.output.costing_value() * sel).max(1.0),
                    source: Provenance::PredicateDefault,
                },
            };
        }
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Window {
            input,
            partition_limit: None,
            ..
        }
        | LogicalPlan::Sort { input, .. } => return assess(input, ctes),
        LogicalPlan::Unnest { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window {
            input,
            partition_limit: Some(_),
            ..
        }
        | LogicalPlan::Limit { input, .. } => {
            let input_estimate = assess(input, ctes);
            used_default = input_estimate.uses_default();
            let child = input_estimate.cardinality();
            let est_rows = unary_rows(plan, child.est_rows, |key| ndv(input, key, true));
            if let LogicalPlan::Limit {
                fetch: Some(fetch), ..
            } = plan
            {
                let fetch = Estimate::Upper {
                    limit: *fetch as u64,
                    source: Provenance::Limit,
                }
                .as_rows();
                let (limit, limit_source) = input_estimate
                    .output
                    .certificate()
                    .filter(|(n, _)| *n < fetch.costing_value())
                    .unwrap_or((fetch.costing_value(), Provenance::Limit));
                let output = Estimate::Capped {
                    point: est_rows.min(limit),
                    point_source: if used_default {
                        Provenance::MixedDefault
                    } else {
                        Provenance::Logical
                    },
                    limit,
                    limit_source,
                };
                return RowEstimate {
                    base: input_estimate.base,
                    output,
                };
            }
            let bound = match plan {
                LogicalPlan::Aggregate {
                    group_exprs,
                    grouping_sets,
                    default_groups,
                    ..
                } if !group_exprs.is_empty()
                    && grouping_sets.is_empty()
                    && default_groups.is_empty() =>
                {
                    stats.and_then(|stats| {
                        group_bound(
                            input,
                            group_exprs,
                            stats,
                            definitions.get_or_init(|| cte_definitions(ctes)),
                        )
                    })
                }
                _ => None,
            };
            if let Some(limit) = bound {
                let upper = Estimate::Upper {
                    limit,
                    source: Provenance::GroupDomain,
                }
                .as_rows();
                let limit = upper.costing_value();
                let output = if limit < est_rows {
                    upper
                } else {
                    Estimate::Capped {
                        point: est_rows,
                        point_source: if used_default {
                            Provenance::MixedDefault
                        } else {
                            ndv_source.unwrap_or(Provenance::Logical)
                        },
                        limit,
                        limit_source: Provenance::GroupDomain,
                    }
                };
                return RowEstimate {
                    base: input_estimate.base,
                    output,
                };
            }
            CardinalityEstimate { est_rows, ..child }
        }
        LogicalPlan::Union { inputs, .. } => {
            let bound = set_bound(None, inputs.iter().map(|p| child_estimate(p, ctes)));
            CardinalityEstimate {
                est_rows: bound.est_rows.max(1.0),
                base_rows: bound.base_rows.max(1.0),
            }
        }
        LogicalPlan::Join { left, right, .. } => {
            let (l, r) = (child_estimate(left, ctes), child_estimate(right, ctes));
            join_rows(plan, l, r, |side, key| ndv(side, key, false))
        }
    };
    RowEstimate::modeled(
        rows,
        if used_default {
            Provenance::MixedDefault
        } else {
            ndv_source.unwrap_or(Provenance::Logical)
        },
    )
}
