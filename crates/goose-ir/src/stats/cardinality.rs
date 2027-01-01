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

mod join;
mod origin;

use std::collections::HashMap;

use crate::Expr;
use crate::LogicalPlan;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::split_conjunction_ref;
use crate::stats::CardinalityEstimate;
use crate::stats::Estimate;
use crate::stats::Provenance;
use crate::stats::RowEstimate;
pub use crate::stats::cardinality::join::foreign_key_overlap;
use crate::stats::cardinality::join::join_rows;
pub use crate::stats::cardinality::join::join_rows_with_split;
pub(crate) use crate::stats::cardinality::origin::ColumnNdvMode;
pub(crate) use crate::stats::cardinality::origin::column_id_ndv;
pub use crate::stats::cardinality::origin::distinct_tuple_bound;
pub use crate::stats::cardinality::origin::equi_join_key_domain;
use crate::stats::cardinality::origin::group_bound;
use crate::stats::cardinality::origin::group_key_domain_with_stats;
pub use crate::stats::cardinality::origin::key_domain;
use crate::stats::cardinality::origin::key_domain_with_stats;
pub use crate::stats::cardinality::origin::key_ndv_expr_with_ctes;
pub use crate::stats::cardinality::origin::key_range;
pub use crate::stats::cardinality::origin::partition_key_domain;
pub use crate::stats::cardinality::origin::partition_keys_meet_ndv;
use crate::stats::cardinality::origin::resolve_column_origin;
pub use crate::stats::cardinality::origin::source_column;
use crate::stats::estimate_predicate_selectivity;
pub use crate::stats::join_risk::JoinEstimate;
pub use crate::stats::join_risk::price_join_uncertainty;
pub use crate::stats::join_risk::uncertain_join;

pub const DEFAULT_BASE_ROWS: f64 = 10_000.0;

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
    let mut estimate =
        crate::stats::scan_cardinality(spec, filters, stats, None, Some(DEFAULT_BASE_ROWS))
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
    let (sel, source) = crate::stats::range_selectivity::conjunction_fraction(
        filters.iter().flat_map(split_conjunction_ref),
        &cur.schema(),
        &|field| {
            let origin = resolve_column_origin(cur, field.column_id(), ctes)?;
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
    crate::stats::estimate_group_count(rows, &keys.iter().map(ndv).collect::<Vec<_>>())
}

/// Conservative grouped-row estimate that falls back to `rows` (never a 0.35 guess)
/// when any non-constant grouping key has an unknown distinct count.
pub fn strict_grouped_rows(
    keys: &[Expr],
    rows: f64,
    mut ndv: impl FnMut(&Expr) -> Option<u64>,
) -> f64 {
    if keys.is_empty() {
        return 1.0;
    }
    let mut prod = 1.0_f64;
    let mut known = false;
    for key in keys {
        if !key.any_expr(&mut |node| matches!(node, Expr::Column { .. })) {
            known = true;
            continue;
        }
        let Some(d) = ndv(key) else {
            return rows;
        };
        prod = (prod * (d.max(1) as f64)).min(rows);
        known = true;
    }
    if known { prod.max(1.0).min(rows) } else { rows }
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

/// Sum the input cardinalities of a UNION before applying any row floor.
pub fn set_bound(inputs: impl Iterator<Item = CardinalityEstimate>) -> CardinalityEstimate {
    let zero = CardinalityEstimate {
        est_rows: 0.,
        base_rows: 0.,
    };
    inputs.fold(zero, |a, b| CardinalityEstimate {
        est_rows: a.est_rows + b.est_rows,
        base_rows: a.base_rows + b.base_rows,
    })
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
                    let mut sels: Vec<f64> = split_conjunction_ref(predicate)
                        .into_iter()
                        .filter(|c| !spec.filters.contains(c))
                        .map(estimate_predicate_selectivity)
                        .collect();
                    crate::stats::combine_conjunctive_selectivities(&mut sels)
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
            let bound = set_bound(inputs.iter().map(|p| child_estimate(p, ctes)));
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
