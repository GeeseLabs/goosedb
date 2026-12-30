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

//! Cost of reading a filtered scan once into a shared buffer or once per consumer.

use std::collections::HashSet;

use crate::Expr;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::stats::cardinality::estimate_cardinality;
use crate::stats::estimate_predicate_selectivity;
use crate::stats::reduction::filter_input;

/// Scanned bytes up to which repeating a scan is always fine. Buffering less than this saves
/// little and hides the table's statistics and runtime filters from its consumers.
const REPEATABLE_SCAN_BYTES: f64 = 4.0 * 1024.0 * 1024.0;

/// Work to stream a buffered byte, relative to decoding it from the table. Writing the buffer
/// costs as much as decoding.
const BUFFER_READ_WEIGHT: f64 = 0.2;

fn predicate_width(predicate: &Expr, schema: &Schema) -> f64 {
    let mut names = HashSet::new();
    predicate.referenced_columns(&mut names);
    let fields = schema.fields.iter().filter(|f| names.contains(&f.name));
    fields
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum()
}

/// What one consumer reads from the shared relation.
#[derive(Clone, Copy, Debug)]
pub struct ConsumerRead {
    kept: f64,
    predicate_width: f64,
}

impl ConsumerRead {
    pub const EVERY_ROW: Self = Self {
        kept: 1.0,
        predicate_width: 0.0,
    };

    /// A consumer that applies `predicate` directly to the relation with `schema`.
    pub fn filtered(predicate: &Expr, schema: &Schema) -> Self {
        Self {
            kept: estimate_predicate_selectivity(predicate),
            predicate_width: predicate_width(predicate, schema),
        }
    }
}

/// Whether scanning for every consumer of `definition` costs no more than buffering its output.
///
/// A scan decodes predicate columns for every row and the other columns for matching rows, so
/// a consumer's own predicate narrows a private scan but not the shared one. Unfiltered, small
/// and unmeasured scans always repeat: writing a whole table costs as much as reading it again.
pub fn repeats_cheaply(
    definition: &LogicalPlan,
    consumers: &[ConsumerRead],
    stats: &dyn StatisticsProvider,
) -> bool {
    let (LogicalPlan::TableScan(scan), _) = filter_input(definition) else {
        return false;
    };
    let mut filters: Vec<&Expr> = scan.filters.iter().collect();
    let mut node = definition;
    while let LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } = node {
        if let LogicalPlan::Filter { predicate, .. } = node
            && !filters.contains(&predicate)
        {
            filters.push(predicate);
        }
        node = input;
    }
    let measured = stats
        .table_stats(&scan.table_name)
        .is_some_and(|table| table.num_rows.is_some());
    if filters.is_empty() || !measured {
        return true;
    }
    let rows = estimate_cardinality(definition, Some(stats));
    let filter_width: f64 = filters
        .iter()
        .map(|filter| predicate_width(filter, &scan.schema))
        .sum();
    let width = definition.schema_ref().nominal_row_bytes() as f64;
    if rows.base_rows * (filter_width + width) <= REPEATABLE_SCAN_BYTES {
        return true;
    }
    let filtering = rows.base_rows * filter_width;
    let reads = consumers.len() as f64 * BUFFER_READ_WEIGHT;
    let shared = filtering + rows.est_rows * width * (2.0 + reads);
    let repeated: f64 = consumers
        .iter()
        .map(|consumer| {
            let payload = (width - consumer.predicate_width).max(0.0);
            filtering + rows.est_rows * (consumer.predicate_width + consumer.kept * payload)
        })
        .sum();
    repeated <= shared
}
