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

use crate::BinaryOp;
use crate::ColumnId;
use crate::Expr;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::split_conjunction_ref;
use crate::stats::Estimate;
use crate::stats::Provenance;
use crate::stats::cardinality::DEFAULT_BASE_ROWS;
use crate::stats::estimate_predicate_selectivity;
use crate::stats::reduction::InputNode;
use crate::stats::reduction::ReductionInput;
use crate::stats::reduction::base_rows;
use crate::stats::reduction::selectivity;

/// Marginal key domain through direct projections, or parent-column NDV estimate
/// for single-input-column deterministic expressions (e.g. `DATE_TRUNC('month', d)`).
pub fn key_ndv_expr_with_ctes(
    p: &LogicalPlan,
    expr: &Expr,
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    group_key_domain_with_stats(p, expr, ctes, stats, |t, c| stats.distinct_estimate(t, c))
        .map(crate::stats::Estimate::costing_value)
}

/// Measured non-zero point distinct count of an equijoin key from `equi_join_distinct_estimate`.
pub fn equi_join_key_domain(
    plan: &LogicalPlan,
    key: &Expr,
    stats: Option<&dyn StatisticsProvider>,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    key_domain(plan, key, ctes, |t, c| {
        stats?.equi_join_distinct_estimate(t, c)
    })?
    .point()
    .filter(|&n| n > 0)
}

/// Partitioning key domain with a conservative `sqrt(table_rows)` upper-bound fallback for
/// non-Boolean columns lacking distinct-count metadata, and a 3-value cap for Booleans.
pub fn partition_key_domain(
    plan: &LogicalPlan,
    key: &Expr,
    dt: &crate::DataType,
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> Option<u64> {
    let estimate = key_domain(plan, key, ctes, |table, col| {
        stats.distinct_estimate(table, col).or_else(|| {
            if *dt == crate::DataType::Boolean {
                return None;
            }
            let rows = stats.table_stats(table)?.num_rows?.costing_value();
            let fallback = (rows as f64).sqrt().floor() as u64;
            (fallback > 0).then_some(Estimate::Upper {
                limit: fallback,
                source: Provenance::Unspecified,
            })
        })
    })?;
    let mut domain = estimate.costing_value();
    if *dt == crate::DataType::Boolean {
        domain = domain.min(3);
    }
    Some(domain)
}

/// Returns `true` when the joint partitioning domain of `keys` reaches `min_ndv`.
pub fn partition_keys_meet_ndv<'a>(
    keys: impl IntoIterator<Item = (&'a LogicalPlan, &'a Expr, &'a crate::Schema)>,
    min_ndv: u64,
    stats: &dyn StatisticsProvider,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> bool {
    let mut ndv = 1u64;
    for (plan, key, schema) in keys {
        let Ok(dt) = key.data_type(schema) else {
            return false;
        };
        let Some(domain) = partition_key_domain(plan, key, &dt, stats, ctes) else {
            return false;
        };
        ndv = ndv.saturating_mul(domain);
    }
    ndv >= min_ndv
}

/// Propagate NDV evidence through direct column lineage. A literal predicate
/// gives a hard cap even when the source only supplied a statistical interval.
/// Range or non-equality filters decay the source NDV via the Cardenas/Yao model
/// rather than discarding the estimate.
pub fn key_domain(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    base: impl Fn(&str, &str) -> Option<crate::stats::Estimate<u64>>,
) -> Option<crate::stats::Estimate<u64>> {
    let origin = expression_origin(p, expr, ctes)?;
    domain_from_origin(&origin, None, &base)
}

pub(crate) fn key_domain_with_stats(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: impl Fn(&str, &str) -> Option<crate::stats::Estimate<u64>>,
) -> Option<crate::stats::Estimate<u64>> {
    let origin = expression_origin(p, expr, ctes)?;
    domain_from_origin(&origin, Some(stats), &base)
}

#[stacksafe::stacksafe]
pub(crate) fn group_key_domain_with_stats(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: impl Fn(&str, &str) -> Option<crate::stats::Estimate<u64>>,
) -> Option<crate::stats::Estimate<u64>> {
    group_key_domain_with_stats_ref(p, expr, ctes, stats, &base)
}

#[stacksafe::stacksafe]
fn group_key_domain_with_stats_ref(
    p: &LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &LogicalPlan>,
    stats: &dyn StatisticsProvider,
    base: &impl Fn(&str, &str) -> Option<crate::stats::Estimate<u64>>,
) -> Option<crate::stats::Estimate<u64>> {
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
        Expr::Column { id, .. } => resolve_projected_col_id(p, *id, ctes),
        _ => Some((p, expr, ctes.clone())),
    }
}

#[stacksafe::stacksafe]
fn resolve_projected_col_id<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<(&'a LogicalPlan, &'a Expr, HashMap<u64, &'a LogicalPlan>)> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let i = schema.index_of_id(id)?;
            let inner = exprs.get(i)?;
            resolve_projected_expr(input, inner, ctes)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => resolve_projected_col_id(input, id, ctes),
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_projected_col_id(body, id, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let def = scope.remove(cte_id)?;
            let pos = schema.index_of_id(id)?;
            let def_schema = def.schema_ref();
            let field = def_schema.fields.get(pos)?;
            resolve_projected_col_id(def, field.column_id(), &scope)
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
    base: &impl Fn(&str, &str) -> Option<crate::stats::Estimate<u64>>,
) -> Option<crate::stats::Estimate<u64>> {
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
    let decayed = crate::stats::cardenas_distinct_count(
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
pub(crate) fn group_bound(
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
        if let Expr::Column { id, .. } = node {
            match found {
                None => found = Some(node),
                Some(Expr::Column { id: prev_id, .. }) if prev_id == id => {}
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
            let Expr::Column { id, .. } = col else {
                return GroupKeyOrigin::Unknown;
            };
            let Some((input, inner, scoped)) = resolve_projected_col_id(p, *id, ctes) else {
                return GroupKeyOrigin::Unknown;
            };
            group_expression_origin(input, inner, &scoped)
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

/// Which distinct-value scope [`column_id_ndv`] tracks across joins and filters.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnNdvMode {
    /// Distinct values stored in the source, restricted only by literal predicates.
    Source,
    /// Also bounded by the rows that survive the filters.
    Surviving,
    /// `Surviving` for the smaller side of each join and `Source` for the scan spine, whose
    /// filters the caller applies to the combined key.
    Composite,
}

fn resolve_schema_col_id(expr: &Expr, schema: &Schema) -> Option<ColumnId> {
    let Expr::Column { id, .. } = expr else {
        return None;
    };
    if id.is_bound() {
        return Some(*id);
    }
    let resolved = schema
        .field(crate::properties::column_slot(expr, schema)?)
        .column_id();
    resolved.is_bound().then_some(resolved)
}

/// Check `ColumnId` identity on each predicate before counting its literals so a filter above
/// a join never collides two different columns that share the same display name.
#[stacksafe::stacksafe]
pub(crate) fn literal_domain_for_id(
    predicate: &Expr,
    id: ColumnId,
    resolve: &impl Fn(&Expr) -> Option<ColumnId>,
) -> Option<u64> {
    let column = match predicate {
        Expr::BinaryExpr {
            op, left, right, ..
        } if op.is_logical() => {
            let l = literal_domain_for_id(left, id, resolve);
            let r = literal_domain_for_id(right, id, resolve);
            return if *op == BinaryOp::And {
                l.into_iter().chain(r).min()
            } else {
                Some(l?.saturating_add(r?))
            };
        }
        Expr::BinaryExpr { left, right, .. } if matches!(**left, Expr::Literal(_)) => right,
        Expr::BinaryExpr { left, .. } => left,
        Expr::InList { expr, .. } => expr,
        _ => return None,
    };
    match column.as_ref() {
        Expr::Column { name, .. } if resolve(column) == Some(id) => {
            crate::stats::literal_domain(predicate, name)
        }
        _ => None,
    }
}

/// Shared `ColumnId` NDV lineage estimator over any [`ReductionInput`] plan representation.
#[stacksafe::stacksafe]
pub(crate) fn column_id_ndv<P: ReductionInput>(
    plan: &P,
    id: ColumnId,
    stats: &dyn StatisticsProvider,
    mode: ColumnNdvMode,
) -> Option<u64> {
    if !id.is_bound() {
        return None;
    }
    let surviving = || {
        let rows = base_rows(plan, stats, false)? as f64 * selectivity(plan, stats);
        (rows > 0.0).then(|| rows.ceil() as u64)
    };
    let surviving = (mode == ColumnNdvMode::Surviving).then(surviving).flatten();
    match plan.node() {
        InputNode::Scan(spec) => {
            let slot = spec.schema.index_of_id(id)?;
            if !spec.scan_fields.is_empty() {
                if !spec
                    .scan_fields
                    .iter()
                    .any(|sf| sf.projection == crate::ColumnProjection::Full && sf.col == slot)
                {
                    return None;
                }
            } else if spec.projection.as_ref().is_some_and(|p| !p.contains(&slot)) {
                return None;
            }
            stats
                .distinct_estimate(&spec.table_name, &spec.schema.field(slot).name)
                .map(Estimate::costing_value)
                .into_iter()
                .chain(
                    spec.filters
                        .iter()
                        .filter_map(|e| literal_domain_for_id(e, id, &|c| plan.bare_column(c))),
                )
                .chain(surviving)
                .min()
        }
        InputNode::Filter(input, predicate) => column_id_ndv(input, id, stats, mode)
            .into_iter()
            .chain(literal_domain_for_id(predicate, id, &|c| {
                input.bare_column(c)
            }))
            .chain(surviving)
            .min(),
        InputNode::Project(input, exprs, schema) | InputNode::Aggregate(input, exprs, schema) => {
            let source = input.bare_column(exprs.get(schema.index_of_id(id)?)?)?;
            column_id_ndv(input, source, stats, mode)
        }
        InputNode::Exchange(input) => column_id_ndv(input, id, stats, mode),
        InputNode::Join(left, right, _) => {
            let (source, other) = match (
                left.output_schema().index_of_id(id),
                right.output_schema().index_of_id(id),
            ) {
                (Some(_), None) => (left, right),
                (None, Some(_)) => (right, left),
                _ => return None,
            };
            let smaller = || {
                base_rows(source, stats, false)
                    .zip(base_rows(other, stats, false))
                    .is_some_and(|(source, other)| source < other)
            };
            let mode = if mode == ColumnNdvMode::Composite && smaller() {
                ColumnNdvMode::Surviving
            } else {
                mode
            };
            column_id_ndv(source, id, stats, mode).or_else(|| base_rows(source, stats, true))
        }
        InputNode::Union(inputs, schema) if !inputs.is_empty() => {
            let slot = schema.index_of_id(id)?;
            inputs.iter().try_fold(0u64, |total, input| {
                let schema = input.output_schema();
                let field = schema.fields.get(slot)?;
                Some(total.saturating_add(column_id_ndv(input, field.column_id(), stats, mode)?))
            })
        }
        _ => None,
    }
}

pub(crate) fn expression_origin<'a>(
    p: &'a LogicalPlan,
    expr: &Expr,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    let Expr::Column { id, .. } = expr else {
        return None;
    };
    resolve_column_origin(p, *id, ctes)
}

pub(crate) struct ColumnOrigin<'a> {
    pub(crate) tuple_scan: Option<&'a TableScanSpec>,
    pub(crate) table: &'a str,
    pub(crate) column: String,
    pub(crate) null_padded: bool,
    pub(crate) filtered: bool,
    pub(crate) domain: Option<u64>,
    pub(crate) col_filters: Vec<(&'a Expr, crate::Schema)>,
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
                let dist = crate::stats::range_selectivity::ColumnDistribution::new(
                    col_stats, rows, &field,
                );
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
                let sel = crate::stats::combine_conjunctive_selectivities(&mut dist_rates)
                    .clamp(1e-6, 1.0);
                return (sel, total_rows);
            }
        }
        let mut sels: Vec<f64> = self
            .col_filters
            .iter()
            .map(|(pred, _)| estimate_predicate_selectivity(pred))
            .collect();
        (
            crate::stats::combine_conjunctive_selectivities(&mut sels).clamp(1e-6, 1.0),
            total_rows,
        )
    }

    pub(crate) fn decayed_column_stats(
        &self,
        mut column: crate::stats::ColumnStatistics,
        rows: f64,
        stats: &dyn StatisticsProvider,
    ) -> (crate::stats::ColumnStatistics, f64) {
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
        // Tighten column min/max bounds, null_count, and nan_count via ObservedDomain::intersect.
        let rows_u64 = total_rows
            .unwrap_or(rows)
            .max(1.0)
            .ceil()
            .max(column.null_count.unwrap_or(0) as f64) as u64;
        let col_dt = column
            .min_value
            .as_ref()
            .or(column.max_value.as_ref())
            .map(crate::ScalarValue::data_type);
        let mut observed: Option<crate::domain::ObservedDomain> = None;
        for (pred, schema) in &self.col_filters {
            if let Some((_, dom)) = crate::domain::ProvenDomain::from_predicate(pred, schema) {
                if !dom.may_be_null() {
                    column.null_count = Some(0);
                }
                if col_dt.as_ref().is_some_and(|dt| dt != dom.data_type()) {
                    continue;
                }
                let obs = observed.get_or_insert_with(|| {
                    crate::domain::ObservedDomain::from_stats(dom.data_type(), &column, rows_u64)
                });
                if obs.data_type() == dom.data_type() {
                    *obs = obs.intersect(&dom.to_observed());
                }
            }
        }
        if let Some(obs) = observed {
            if !obs.may_be_null() {
                column.null_count = Some(0);
            }
            if obs.data_type().is_float() && !obs.may_be_nan() {
                column.nan_count = Some(0);
            }
            if let Some((lo, hi)) = obs.hull_bounds() {
                if let Some(lo) = lo {
                    column.min_value = Some(lo.clone());
                }
                if let Some(hi) = hi {
                    column.max_value = Some(hi.clone());
                }
            }
        }
        (column, surviving)
    }
}

#[stacksafe::stacksafe]
pub(crate) fn resolve_column_origin<'a>(
    p: &'a LogicalPlan,
    id: ColumnId,
    ctes: &HashMap<u64, &'a LogicalPlan>,
) -> Option<ColumnOrigin<'a>> {
    match p {
        LogicalPlan::TableScan(spec) => {
            let proj = spec.projected_schema();
            let resolved_idx = proj.index_of_id(id)?;
            let col_name = proj.field(resolved_idx).name.as_str();
            let target_id = proj.field(resolved_idx).column_id();
            let mut col_filters = Vec::new();
            for f in &spec.filters {
                for conjunct in split_conjunction_ref(f) {
                    let mut refs = HashSet::new();
                    conjunct.referenced_ids_in(&spec.schema, &mut refs);
                    if target_id.is_bound() && refs.contains(&target_id) {
                        col_filters.push((conjunct, spec.schema.clone()));
                    }
                }
            }
            let domain = spec
                .filters
                .iter()
                .filter_map(|f| {
                    literal_domain_for_id(f, target_id, &|e| resolve_schema_col_id(e, &spec.schema))
                })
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
            let i = schema.index_of_id(id)?;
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
            let i = schema.index_of_id(id)?;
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
            let pos = p.schema_ref().index_of_id(id)?;
            join_column_origin(input, pos, false, ctes)
        }
        LogicalPlan::Limit { input, .. } | LogicalPlan::Sort { input, .. } => {
            let i = input.schema().index_of_id(id)?;
            join_column_origin(input, i, !matches!(p, LogicalPlan::Sort { .. }), ctes)
        }
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            let slot = schema.index_of_id(id)?;
            let field = schema.field(slot);
            let key = field.column_id();
            let mut referenced = HashSet::new();
            predicate.referenced_ids_in(&schema, &mut referenced);
            let mut origin = resolve_column_origin(input, id, ctes)?;
            if referenced.contains(&key) {
                origin.filtered = true;
                for conjunct in split_conjunction_ref(predicate) {
                    let mut refs = HashSet::new();
                    conjunct.referenced_ids_in(&schema, &mut refs);
                    if refs.contains(&key) {
                        origin.col_filters.push((conjunct, schema.as_ref().clone()));
                    }
                }
                origin.domain = origin
                    .domain
                    .into_iter()
                    .chain(literal_domain_for_id(predicate, key, &|e| {
                        resolve_schema_col_id(e, &schema)
                    }))
                    .min();
            }
            Some(origin)
        }
        LogicalPlan::WithCtes { ctes: defs, body } => {
            let mut scoped = ctes.clone();
            for def in defs {
                scoped.insert(def.id, &def.plan);
            }
            resolve_column_origin(body, id, &scoped)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            let mut scope = ctes.clone();
            let def = scope.remove(cte_id)?;
            let pos = schema.index_of_id(id)?;
            let def_schema = def.schema_ref();
            let field = def_schema.fields.get(pos)?;
            let mut origin = resolve_column_origin(def, field.column_id(), &scope)?;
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
            let pos = schema.index_of_id(id)?;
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
    let mut origin = resolve_column_origin(input, field.column_id(), ctes)?;
    origin.null_padded |= null_padded;
    Some(origin)
}
