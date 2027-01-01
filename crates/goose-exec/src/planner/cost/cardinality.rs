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

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::reduction;
use goose_ir::stats::reduction::InputNode;
use goose_ir::stats::reduction::ReductionInput;
use goose_ir::stats::reduction::filter_input;
use goose_vector::TableSource;

use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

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

    fn split_equality_rows(&self, table: &str, filters: &[Expr]) -> Option<f64> {
        split_equality_rows(filters, self.catalog.get(table))
    }

    fn sampled_selectivity(&self, table: &str, filters: &[Expr]) -> Option<f64> {
        self.stats?.sampled_selectivity(table, filters)
    }

    fn supports_sub_column_projection(
        &self,
        table: &str,
        column_idx: usize,
        projection: goose_ir::ColumnProjection,
    ) -> bool {
        self.catalog
            .get(table)
            .map(|s| s.supports_sub_column_projection(column_idx, projection))
            .unwrap_or_else(|| {
                self.stats.is_some_and(|s| {
                    s.supports_sub_column_projection(table, column_idx, projection)
                })
            })
    }
}

/// Split domains may overlap even when each split has an exact local NDV.
pub(crate) fn split_equality_rows(
    filters: &[Expr],
    source: Option<&Arc<dyn TableSource>>,
) -> Option<f64> {
    let (column, value) = goose_ir::stats::single_equality(filters)?;
    source?.estimated_equality_rows(column, value)
}

pub(crate) fn scan(
    spec: &TableScanSpec,
    filters: &[Expr],
    catalog: &Catalog,
    stats: Option<&dyn StatisticsProvider>,
    fallback: Option<f64>,
) -> Option<CardinalityEstimate> {
    let overlay = CatalogStatsOverlay::new(catalog, stats);
    let matching = overlay.split_equality_rows(&spec.table_name, filters);
    goose_ir::stats::scan_cardinality(spec, filters, Some(&overlay), matching, fallback)
        .map(goose_ir::stats::RowEstimate::cardinality)
}

impl ReductionInput for PhysicalPlan {
    fn node(&self) -> InputNode<'_, Self> {
        match self {
            Self::Scan { spec } => InputNode::Scan(spec),
            Self::Values { rows, .. } => InputNode::Values(rows.len()),
            Self::Filter { input, predicate } => InputNode::Filter(input, predicate),
            Self::Project {
                input,
                exprs,
                schema,
            } => InputNode::Project(input, exprs, schema),
            Self::Exchange { input, .. } => InputNode::Exchange(input),
            Self::HashAgg {
                input,
                group_exprs,
                schema,
                ..
            } => InputNode::Aggregate(input, group_exprs, schema),
            Self::HashJoin {
                left,
                right,
                join_type,
                ..
            } => InputNode::Join(left, right, Some(*join_type)),
            Self::AsofJoin { left, right, .. } => InputNode::Join(left, right, None),
            Self::Union { inputs, schema } => InputNode::Union(inputs, schema),
            Self::WithCtes { body: input, .. }
            | Self::Unnest { input, .. }
            | Self::Expand { input, .. }
            | Self::Sort { input, .. }
            | Self::Window {
                input,
                partition_limit: None,
                ..
            } => InputNode::Unary {
                input,
                reduces: false,
            },
            Self::ExchangeSource {
                has_filter_or_reduction,
                estimated_base_rows,
                ..
            } => InputNode::Leaf {
                rows: *estimated_base_rows,
                reduces: *has_filter_or_reduction,
            },
            Self::EmptyRelation {
                produce_one_row, ..
            } => InputNode::Leaf {
                rows: Some(u64::from(*produce_one_row)),
                reduces: true,
            },
            Self::Sink { .. } => InputNode::Leaf {
                rows: Some(1),
                reduces: true,
            },
            _ => self.unary_input().map_or(
                InputNode::Leaf {
                    rows: None,
                    reduces: true,
                },
                |input| InputNode::Unary {
                    input,
                    reduces: true,
                },
            ),
        }
    }

    fn output_schema(&self) -> Cow<'_, Schema> {
        self.schema_ref()
    }

    fn equi_keys(&self) -> (Cow<'_, [(Expr, Expr)]>, bool) {
        match self {
            Self::HashJoin { on, filter, .. } => (Cow::Borrowed(on), filter.is_some()),
            _ => (Cow::Borrowed(&[]), false),
        }
    }
}

pub fn plan_has_filter_or_reduction(plan: &PhysicalPlan) -> bool {
    reduction::has_filter_or_reduction(plan)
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
    crate::planner::properties::join_input_slots(slot, ls.len(), output_projection.as_ref()).0?;
    if !plan_has_filter_or_reduction(right) {
        return None;
    }
    let build = estimated_filter_rows(right, catalog)?;
    let probe = estimated_filter_rows(left, catalog)?;
    goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &right.schema_ref())
        .filter_map(|(l, _)| key_ndv(left, ls.field(l).column_id(), catalog))
        .map(|ndv| probe * (build / ndv.max(1) as f64).min(1.))
        .reduce(f64::min)
}

pub fn estimated_scan_rows(spec: &goose_ir::TableScanSpec, catalog: &Catalog) -> Option<f64> {
    scan(spec, &spec.filters, catalog, None, None).map(|e| e.est_rows)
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
                    |e| key_ndv(input, input.bare_column(e)?, catalog),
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
    reduction::selectivity(p, &CatalogStatsOverlay::new(catalog, stats))
}

/// Unfiltered rows of the scans below `plan`. Stage scheduling also prices the scans of
/// blocking nodes.
pub fn plan_base_rows(plan: &PhysicalPlan, catalog: &Catalog) -> Option<u64> {
    reduction::base_rows(plan, &CatalogStatsOverlay::new(catalog, None), false)
}

pub(crate) fn fact_rows(plan: &PhysicalPlan, catalog: &Catalog) -> Option<u64> {
    reduction::base_rows(plan, &CatalogStatsOverlay::new(catalog, None), true)
}

pub fn key_ndv(plan: &PhysicalPlan, id: ColumnId, catalog: &Catalog) -> Option<u64> {
    key_ndv_with_stats(plan, id, catalog, None)
}

pub(crate) fn key_ndv_with_stats(
    plan: &PhysicalPlan,
    id: ColumnId,
    catalog: &Catalog,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<u64> {
    reduction::key_ndv(plan, id, &CatalogStatsOverlay::new(catalog, stats))
}
