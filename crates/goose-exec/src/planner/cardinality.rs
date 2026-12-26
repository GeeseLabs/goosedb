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

//! Physical estimates shared by join planning, aggregation and exchange filtering.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::cardinality::DEFAULT_BASE_ROWS;
use goose_ir::stats::literal_domain;
use goose_vector::TableSource;

use super::PhysicalPlan;
use crate::operators::hash_agg::HashAggMode;

pub type Catalog = HashMap<String, Arc<dyn TableSource>>;

/// Adapts a live `Catalog` with an optional external `StatisticsProvider` into a
/// single `StatisticsProvider` for logical and physical cardinality estimation.
pub(crate) struct CatalogStatsOverlay<'a> {
    catalog: &'a Catalog,
    stats: Option<&'a dyn StatisticsProvider>,
}

impl<'a> CatalogStatsOverlay<'a> {
    pub(crate) fn new(catalog: &'a Catalog, stats: Option<&'a dyn StatisticsProvider>) -> Self {
        Self { catalog, stats }
    }
}

impl StatisticsProvider for CatalogStatsOverlay<'_> {
    fn table_stats(&self, table: &str) -> Option<goose_ir::TableStatistics> {
        let source = self.catalog.get(table);
        let fallback = self.stats.and_then(|s| s.table_stats(table));
        (source.is_some() || fallback.is_some()).then(|| goose_ir::TableStatistics {
            num_rows: source
                .and_then(|s| s.estimated_row_count())
                .or_else(|| fallback.as_ref()?.num_rows),
            total_byte_size: source
                .and_then(|s| s.estimated_size_bytes())
                .or_else(|| fallback.as_ref()?.total_byte_size),
        })
    }

    fn column_stats(&self, table: &str, col: &str) -> Option<goose_ir::ColumnStatistics> {
        self.stats
            .and_then(|s| s.column_stats(table, col))
            .or_else(|| self.catalog.get(table)?.column_stats(col))
    }

    fn distinct_estimate(&self, table: &str, col: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.stats
            .and_then(|s| s.column_stats(table, col))
            .and_then(|s| s.distinct_count)
            .or_else(|| self.catalog.get(table)?.distinct_estimate(col))
            .or_else(|| self.stats?.distinct_estimate(table, col))
    }

    fn column_distinct_count(&self, table: &str, col: &str) -> Option<u64> {
        self.catalog
            .get(table)
            .and_then(|s| s.estimated_distinct_count(col))
            .or_else(|| self.stats?.column_distinct_count(table, col))
    }

    fn integer_bounds(&self, table: &str, col: &str) -> Option<(i128, i128)> {
        self.stats
            .and_then(|s| s.integer_bounds(table, col))
            .or_else(|| self.catalog.get(table)?.integer_bounds(col))
    }

    fn equality_rows(&self, table: &str, col: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        // Source split frequencies only apply to single-equality scans via `split_equality_rows`.
        self.stats?.equality_rows(table, col, value)
    }

    fn sampled_selectivity(&self, table: &str, filters: &[Expr]) -> Option<f64> {
        self.stats?.sampled_selectivity(table, filters)
    }
}

/// Split domains may overlap even when each split has an exact local NDV.
pub(crate) fn split_equality_rows(
    filters: &[Expr],
    source: Option<&Arc<dyn TableSource>>,
) -> Option<f64> {
    let (predicate, rest) = filters.split_first()?;
    if rest.iter().any(|other| other != predicate) {
        return None;
    }
    let Expr::BinaryExpr {
        left,
        op: goose_ir::BinaryOp::Eq,
        right,
        ..
    } = predicate
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column { name, .. }, Expr::Literal(v))
        | (Expr::Literal(v), Expr::Column { name, .. }) => source?.estimated_equality_rows(name, v),
        _ => None,
    }
}

pub(super) fn scan(
    spec: &TableScanSpec,
    filters: &[Expr],
    catalog: &Catalog,
    stats: Option<&dyn StatisticsProvider>,
    fallback: Option<f64>,
) -> Option<CardinalityEstimate> {
    let overlay = CatalogStatsOverlay::new(catalog, stats);
    let matching = split_equality_rows(filters, catalog.get(&spec.table_name));
    goose_ir::stats::scan_cardinality(spec, filters, Some(&overlay), matching, fallback)
        .map(goose_ir::stats::RowEstimate::cardinality)
}
pub(crate) fn plan_has_filter_or_reduction(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { spec } => !spec.filters.is_empty(),
        PhysicalPlan::Values { .. } => false,
        PhysicalPlan::ExchangeSource {
            has_filter_or_reduction,
            ..
        } => *has_filter_or_reduction,
        PhysicalPlan::Window {
            partition_limit: Some(_),
            ..
        } => true,
        PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. }
        | PhysicalPlan::Window { input, .. }
        | PhysicalPlan::WithCtes { body: input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::Exchange { input, .. }
        | PhysicalPlan::Project { input, .. } => plan_has_filter_or_reduction(input),
        PhysicalPlan::Union { inputs, .. } => inputs.iter().any(plan_has_filter_or_reduction),
        _ => true,
    }
}

pub fn estimated_filter_rows(p: &PhysicalPlan, catalog: &Catalog) -> Option<f64> {
    filter_rows(p, catalog, &HashMap::new())
}

/// Estimate distinct values originating on an inner join's probe. A build
/// duplicate may repeat a probe row, but cannot add a distinct probe value.
/// This estimate only prices publishing an already-required broadcast.
pub fn published_probe_keys(plan: &PhysicalPlan, slot: usize, catalog: &Catalog) -> Option<f64> {
    let PhysicalPlan::Exchange {
        input,
        partitioning: Partitioning::Broadcast,
    } = plan
    else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        null_equals_null,
        output_projection,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let ls = left.schema_ref();
    super::properties::join_input_slots(slot, ls.len(), output_projection.as_ref()).0?;
    if !plan_has_filter_or_reduction(right) {
        return None;
    }
    let build = estimated_filter_rows(right, catalog)?;
    let probe = estimated_filter_rows(left, catalog)?;
    goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &right.schema_ref())
        .filter_map(|(l, _)| key_ndv(left, &ls.field(l).name, catalog))
        .map(|ndv| probe * (build / ndv.max(1) as f64).min(1.))
        .reduce(f64::min)
}

pub fn estimated_scan_rows(spec: &goose_ir::TableScanSpec, catalog: &Catalog) -> Option<f64> {
    scan(spec, &spec.filters, catalog, None, None).map(|e| e.est_rows)
}

/// Both estimates follow projection/partition boundaries. Charge a pulled-up
/// predicate once when the scan already contains the same expression.
fn filter_input(mut plan: &PhysicalPlan) -> (&PhysicalPlan, f64) {
    let mut factor = 1.0;
    loop {
        plan = match plan {
            PhysicalPlan::Filter { input, predicate } => {
                if !matches!(input.as_ref(), PhysicalPlan::Scan {spec} if spec.filters.contains(predicate))
                {
                    factor *= goose_ir::stats::estimate_predicate_selectivity(predicate);
                }
                input
            }
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Exchange { input, .. } => input,
            _ => return (plan, factor),
        };
    }
}

pub fn filter_rows(p: &PhysicalPlan, catalog: &Catalog, ctes: &HashMap<u64, f64>) -> Option<f64> {
    let (node, factor) = filter_input(p);
    let rows = match node {
        PhysicalPlan::Scan { spec } => estimated_scan_rows(spec, catalog)?,
        PhysicalPlan::CteRef { id, .. } => *ctes.get(id)?,
        PhysicalPlan::Limit { input, skip, fetch } => goose_ir::stats::cardinality::limited_rows(
            filter_rows(input, catalog, ctes)?,
            *skip,
            *fetch,
        ),
        PhysicalPlan::TopN { input, fetch, .. } => goose_ir::stats::cardinality::limited_rows(
            filter_rows(input, catalog, ctes)?,
            0,
            Some(*fetch),
        ),
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Final | HashAggMode::Single,
            group_exprs,
            input,
            ..
        } => {
            if group_exprs.is_empty() {
                1.0
            } else {
                goose_ir::stats::cardinality::grouped_rows(
                    group_exprs,
                    filter_rows(input, catalog, ctes)?,
                    |e| key_ndv(input, bare(e)?, catalog),
                )
            }
        }
        PhysicalPlan::HashJoin {
            left, join_type, ..
        } if join_type.appends_subquery_value() => filter_rows(left, catalog, ctes)?,
        // A right semi join keeps a subset of its build rows.
        PhysicalPlan::HashJoin {
            right,
            join_type: JoinType::RightSemi,
            ..
        } => filter_rows(right, catalog, ctes)? * 0.25,
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } if matches!(
            join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Inner
        ) =>
        {
            let probe = filter_rows(left, catalog, ctes)?;
            if *join_type == JoinType::Inner && !plan_has_filter_or_reduction(right) {
                probe
            } else {
                probe * 0.25
            }
        }
        _ => plan_base_rows(node, catalog)? as f64,
    };
    Some(factor * rows)
}

pub(crate) fn selectivity(
    p: &PhysicalPlan,
    catalog: &Catalog,
    stats: Option<&dyn StatisticsProvider>,
) -> f64 {
    let (node, factor) = filter_input(p);
    let fraction = match node {
        PhysicalPlan::Scan { spec } => {
            let c = scan(spec, &spec.filters, catalog, stats, Some(DEFAULT_BASE_ROWS))
                .expect("eager planning provides a scan cardinality fallback");
            (c.est_rows / c.base_rows.max(1.0)).clamp(0.0, 1.0)
        }
        PhysicalPlan::HashJoin {
            left, right, on, ..
        } => {
            let flipped =
                fact_rows(right, catalog).unwrap_or(0) > fact_rows(left, catalog).unwrap_or(0);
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
                        key_ndv(build, bare(b)?, catalog)? as f64
                            / key_ndv(probe, bare(p)?, catalog)?.max(1) as f64,
                    )
                })
                .reduce(f64::min)
                .unwrap_or(1.0);
            selectivity(probe, catalog, stats)
                * (selectivity(build, catalog, stats) * coverage.max(1.0)).min(1.0)
        }
        PhysicalPlan::Union { inputs, .. } if !inputs.is_empty() => {
            let mut total = 0.0;
            let mut selected = 0.0;
            for input in inputs {
                let Some(rows) =
                    fact_rows(input, catalog).or_else(|| plan_base_rows(input, catalog))
                else {
                    return factor;
                };
                let rows = rows as f64;
                total += rows;
                selected += rows * selectivity(input, catalog, stats);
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

pub(crate) fn plan_base_rows(plan: &PhysicalPlan, catalog: &Catalog) -> Option<u64> {
    base_rows(plan, catalog, false)
}

pub(crate) fn fact_rows(plan: &PhysicalPlan, catalog: &Catalog) -> Option<u64> {
    base_rows(plan, catalog, true)
}

// An eager fact input can only follow a filter, projection, exchange, inner
// probe, or union of fact inputs. Stage scheduling also prices the underlying
// scans of blocking nodes.
fn base_rows(plan: &PhysicalPlan, catalog: &Catalog, fact: bool) -> Option<u64> {
    match plan {
        PhysicalPlan::Scan { spec } => catalog
            .get(&spec.table_name)?
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        PhysicalPlan::Values { rows, .. } => Some(rows.len() as u64),
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Exchange { input, .. } => base_rows(input, catalog, fact),
        PhysicalPlan::HashJoin {
            right,
            join_type: JoinType::RightSemi,
            ..
        } if !fact => base_rows(right, catalog, fact),
        PhysicalPlan::HashJoin {
            left, join_type, ..
        } if !fact || *join_type == JoinType::Inner => base_rows(left, catalog, fact),
        PhysicalPlan::Union { inputs, .. } if !inputs.is_empty() => {
            inputs.iter().try_fold(0u64, |n, i| {
                Some(n.saturating_add(base_rows(i, catalog, fact)?))
            })
        }
        _ if fact => None,
        PhysicalPlan::AsofJoin { left, .. } | PhysicalPlan::WithCtes { body: left, .. } => {
            plan_base_rows(left, catalog)
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row, ..
        } => Some(u64::from(*produce_one_row)),
        PhysicalPlan::Union { inputs, .. } => inputs.iter().try_fold(0u64, |n, i| {
            Some(n.saturating_add(plan_base_rows(i, catalog)?))
        }),
        PhysicalPlan::ExchangeSource {
            estimated_base_rows,
            ..
        } => *estimated_base_rows,
        PhysicalPlan::Sink { .. } => Some(1),
        p => plan_base_rows(p.unary_input()?, catalog),
    }
}

pub(crate) fn key_ndv(p: &PhysicalPlan, name: &str, catalog: &Catalog) -> Option<u64> {
    match p {
        PhysicalPlan::Scan { spec } => {
            let table = catalog.get(&spec.table_name)?;
            table
                .estimated_distinct_count(name)
                .into_iter()
                .chain(spec.filters.iter().filter_map(|e| literal_domain(e, name)))
                .min()
        }
        PhysicalPlan::Project {
            input,
            schema,
            exprs,
        } => key_ndv(input, bare(&exprs[schema.index_of(name)?])?, catalog),
        PhysicalPlan::Filter { input, predicate } => key_ndv(input, name, catalog)
            .into_iter()
            .chain(literal_domain(predicate, name))
            .min(),
        PhysicalPlan::Exchange { input, .. } => key_ndv(input, name, catalog),
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            schema,
            ..
        } => {
            // HashAgg outputs group_exprs as its leading schema columns in order.
            let expr = group_exprs.get(schema.index_of(name)?)?;
            key_ndv(input, bare(expr)?, catalog)
        }
        PhysicalPlan::HashJoin { left, right, .. } | PhysicalPlan::AsofJoin { left, right, .. } => {
            let source = match (left.schema().index_of(name), right.schema().index_of(name)) {
                (Some(_), None) => left,
                (None, Some(_)) => right,
                _ => return None,
            };
            key_ndv(source, name, catalog).or_else(|| fact_rows(source, catalog))
        }
        PhysicalPlan::Union { inputs, schema } if !inputs.is_empty() => {
            let idx = schema.index_of(name)?;
            inputs.iter().try_fold(0u64, |acc, input| {
                let input_schema = input.schema();
                let field = input_schema.fields.get(idx)?;
                Some(acc.saturating_add(key_ndv(input, &field.name, catalog)?))
            })
        }
        _ => None,
    }
}

pub(crate) fn bare(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column { name, .. } => Some(name),
        _ => None,
    }
}
