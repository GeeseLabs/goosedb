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

//! Expected scan bytes after equality joins restrict or stop their probe scans.
//!
//! Admission sums the projected bytes of every scan, which is what a query may read. Two
//! run-time effects can make a query with small build sides read far less:
//!
//! - A build with few distinct integer keys publishes its exact key list, and the probe scan skips
//!   each storage unit whose bounds hold none of them.
//! - A semi join that builds on its preserved side stops the probe once every build key has
//!   matched.
//!
//! Both are priced from resident metadata only. Whenever the evidence is missing, or the engine
//! would not apply the effect, the scan keeps its full input size.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::properties::column_slot;
use goose_ir::stats::cardinality as rows;
use goose_vector::BloomFilter;
use goose_vector::TableSource;

use crate::planner::cost::cardinality;
use crate::planner::cost::size::PlanSizer;
use crate::planner::estimate_scan_work_with_stats;

/// Below this spread a storage unit holds a narrow slice of the key domain, so probe rows do not
/// arrive in an order that is independent of the key.
const MIN_INDEPENDENT_KEY_SPREAD: f64 = 0.5;

/// Distinct build keys that restrict one output column of a plan node.
#[derive(Clone, Copy)]
struct KeyFilter {
    slot: usize,
    keys: f64,
    /// Build rows holding those keys, duplicates included.
    rows: f64,
}

/// Bytes the plan's scans are expected to read. Never exceeds the sum of
/// [`estimate_scan_work_with_stats`] over the same scans.
pub fn estimate_joined_scan_work(
    plan: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut work = ScanWork {
        catalog,
        stats,
        sizes: PlanSizer::new_with_stats(catalog, stats),
        bytes: 0,
    };
    work.visit(plan, &[]);
    work.bytes
}

struct ScanWork<'a> {
    catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    sizes: PlanSizer<'a>,
    bytes: u64,
}

impl ScanWork<'_> {
    #[stacksafe::stacksafe]
    fn visit(&mut self, plan: &LogicalPlan, filters: &[KeyFilter]) {
        match plan {
            LogicalPlan::TableScan(spec) => {
                let full = estimate_scan_work_with_stats(spec, self.catalog, self.stats);
                let kept = filters
                    .iter()
                    .filter_map(|filter| self.surviving_fraction(spec, *filter))
                    .fold(1.0, f64::min);
                self.add(full, kept);
            }
            LogicalPlan::Filter { input, .. } => self.visit(input, filters),
            LogicalPlan::Project { input, exprs, .. } => {
                let schema = input.schema_ref();
                let below: Vec<_> = filters
                    .iter()
                    .filter_map(|filter| {
                        let slot = column_slot(&exprs[filter.slot], &schema)?;
                        Some(KeyFilter { slot, ..*filter })
                    })
                    .collect();
                self.visit(input, &below);
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } if matches!(
                kind.non_asof_join_type(),
                Some(JoinType::Inner | JoinType::LeftSemi)
            ) =>
            {
                let semi = kind.non_asof_join_type() == Some(JoinType::LeftSemi);
                self.visit_join(left, right, semi, condition.as_ref(), filters);
            }
            LogicalPlan::WithCtes { ctes, body } => {
                let saved = self.sizes.save_cte_entries(ctes);
                for def in ctes {
                    // Every reader shares the definition, so no single reader restricts it.
                    self.visit(&def.plan, &[]);
                    self.sizes.record_cte(def.id, &def.plan);
                }
                self.visit(body, filters);
                self.sizes.restore_cte_entries(saved);
            }
            _ => {
                for child in plan.children() {
                    self.visit(child, &[]);
                }
            }
        }
    }

    /// The smaller input builds. Only the probe inherits filters from above and receives the
    /// build's keys.
    fn visit_join(
        &mut self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        semi: bool,
        condition: Option<&Expr>,
        filters: &[KeyFilter],
    ) {
        let (left_rows, right_rows) = (
            self.sizes.size(left).est_rows,
            self.sizes.size(right).est_rows,
        );
        let (on, residual) = self.sizes.split_join_condition(condition, left, right);
        // A semi join with a residual predicate always builds its right input.
        let probe_is_left = right_rows <= left_rows || (semi && residual.is_some());
        let (probe, build, build_rows) = if probe_is_left {
            (left, right, right_rows)
        } else {
            (right, left, left_rows)
        };
        let left_width = left.schema_ref().len();
        let mut below: Vec<_> = filters
            .iter()
            .filter_map(|filter| {
                let slot = if probe_is_left {
                    (filter.slot < left_width).then_some(filter.slot)
                } else if semi {
                    None
                } else {
                    filter.slot.checked_sub(left_width)
                }?;
                Some(KeyFilter { slot, ..*filter })
            })
            .collect();

        let on: Vec<_> = on
            .iter()
            .map(|(l, r)| if probe_is_left { (l, r) } else { (r, l) })
            .collect();
        let probe_schema = probe.schema_ref();
        for &(probe_key, build_key) in &on {
            if let Some(slot) = column_slot(probe_key, &probe_schema) {
                let keys = self.distinct_keys(build, build_key, build_rows);
                below.push(KeyFilter {
                    slot,
                    keys,
                    rows: build_rows,
                });
            }
        }
        let read_before_match = match on.as_slice() {
            &[(probe_key, build_key)] if semi && !probe_is_left => {
                self.early_stop_fraction(probe, probe_key, build, build_key, build_rows)
            }
            _ => None,
        };

        self.visit(build, &[]);
        let before = std::mem::take(&mut self.bytes);
        self.visit(probe, &below);
        let probe_bytes = std::mem::replace(&mut self.bytes, before);
        self.add(probe_bytes, read_before_match.unwrap_or(1.0));
    }

    fn add(&mut self, bytes: u64, fraction: f64) {
        let expected = (bytes as f64 * fraction).ceil() as u64;
        self.bytes = self.bytes.saturating_add(expected.min(bytes));
    }

    fn distinct_keys(&self, plan: &LogicalPlan, key: &Expr, rows: f64) -> f64 {
        self.sizes
            .ndv(plan, key)
            .map_or(rows, |ndv| rows.min(ndv as f64))
            .max(1.0)
    }

    /// Upper bound on the expected share of storage units that hold at least one build key: the
    /// units one key hits, summed over the keys. It covers keys spread over the whole domain, so
    /// a contiguous key range reads less. A build whose key list exceeds the runtime filter's
    /// metadata budget degrades to its range at run time, which may exclude nothing.
    fn surviving_fraction(&self, spec: &TableScanSpec, filter: KeyFilter) -> Option<f64> {
        if !filter.rows.is_finite() || !filter.keys.is_finite() {
            return None;
        }
        let (rows, keys) = (
            filter.rows.max(filter.keys).ceil() as usize,
            filter.keys.ceil() as usize,
        );
        if BloomFilter::metadata_key_bytes(rows, keys) == 0 {
            return None;
        }
        let index = if spec.has_scan_fields() {
            let sf = spec.scan_fields.get(filter.slot)?;
            if sf.projection != goose_ir::ColumnProjection::Full {
                return None;
            }
            sf.col
        } else {
            match &spec.projection {
                Some(columns) => *columns.get(filter.slot)?,
                None => filter.slot,
            }
        };
        let field = spec.schema.fields.get(index)?;
        if !matches!(field.data_type, DataType::Int32 | DataType::Int64) {
            return None;
        }
        let spread = self
            .catalog
            .get(&spec.table_name)?
            .estimated_key_spread(&field.name, &spec.filters)?;
        Some((filter.keys * spread).min(1.0))
    }

    /// Expected share of the probe read before each of `K` build keys has matched once.
    ///
    /// With `N` equally likely keys, collecting `K` given ones takes `N * H(K)` rows on average.
    /// `R` probe rows miss a given key with probability `exp(-R / N)`; one missing key makes the
    /// scan run to the end, so the two outcomes are weighted by the chance of a full match.
    fn early_stop_fraction(
        &mut self,
        probe: &LogicalPlan,
        probe_key: &Expr,
        build: &LogicalPlan,
        build_key: &Expr,
        build_rows: f64,
    ) -> Option<f64> {
        let scan = infallible_scan(probe)?;
        let (probe_table, probe_column) = rows::source_column(probe, probe_key)?;
        let (build_table, build_column) = rows::source_column(build, build_key)?;
        let overlay = cardinality::CatalogStatsOverlay::new(self.catalog, self.stats);
        let stats: &dyn goose_ir::StatisticsProvider = &overlay;
        // A build key outside the probe's range can never match.
        let (probe_min, probe_max) = stats.integer_bounds(probe_table, &probe_column)?;
        let (build_min, build_max) = stats.integer_bounds(build_table, &build_column)?;
        if build_min < probe_min || build_max > probe_max {
            return None;
        }
        let spread = self
            .catalog
            .get(probe_table)?
            .estimated_key_spread(&probe_column, &scan.filters)?;
        if spread < MIN_INDEPENDENT_KEY_SPREAD {
            return None;
        }
        let domain = |table, column: &str| {
            Some(stats.distinct_estimate(table, column)?.costing_value() as f64)
        };
        let domain = domain(probe_table, &probe_column)?
            .max(domain(build_table, &build_column)?)
            .max(1.0);
        let keys = self.distinct_keys(build, build_key, build_rows);
        let probe_rows = self.sizes.size(probe).est_rows.max(1.0);
        let full_match = (-keys * (-probe_rows / domain).exp()).exp();
        let stop = (domain * harmonic(keys) / probe_rows).min(1.0);
        Some(full_match * stop + (1.0 - full_match))
    }
}

/// A probe may only stop early when the rows it leaves unread cannot raise an error.
fn infallible_scan(mut plan: &LogicalPlan) -> Option<&TableScanSpec> {
    let total = |exprs: &[Expr], schema: &Schema| {
        exprs
            .iter()
            .all(|e| goose_function::expr_is_infallible(e, Some(schema)))
    };
    loop {
        plan = match plan {
            LogicalPlan::TableScan(spec) => {
                return (spec.limit.is_none()
                    && spec
                        .filter_schema()
                        .is_ok_and(|fs| total(&spec.filters, &fs)))
                .then_some(spec);
            }
            LogicalPlan::Filter { input, predicate }
                if total(std::slice::from_ref(predicate), &input.schema_ref()) =>
            {
                input
            }
            LogicalPlan::Project { input, exprs, .. } if total(exprs, &input.schema_ref()) => input,
            _ => return None,
        };
    }
}

/// `1 + 1/2 + ... + 1/n`, continuous in `n`.
fn harmonic(n: f64) -> f64 {
    n.ln() + std::f64::consts::EULER_GAMMA + 1.0 / (2.0 * n)
}
