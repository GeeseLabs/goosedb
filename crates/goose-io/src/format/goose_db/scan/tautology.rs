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

//! Stripe-level and page-level zone-map tautology certificates for `.goose` scans backed by the
//! shared tri-state column-statistics predicate algebra in `goose-function::stats`.

use goose_function::predicate::EarlyPredicate;
use goose_function::stats::ColumnStats;
use goose_function::stats::ColumnStatsUnit;
use goose_function::stats::eval_predicates_on_stats;
use goose_ir::DataType;

use crate::goose_db::codec::predicates::page_entry_to_column_stats;
use crate::goose_db::paged::PageIndex;

/// Sound certificate returning `true` only when every row in a stripe of `num_rows` rows is
/// guaranteed to satisfy all `preds` without reading or decoding the column.
pub fn stripe_always_true_by_predicates(
    stats: &ColumnStats,
    num_rows: u64,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    let unit = ColumnStatsUnit::from_stats(stats, Some(num_rows));
    eval_predicates_on_stats(preds, unit, data_type).is_always_true()
}

/// Sound page-level certificate returning `true` when every row in `index.pages[page_idx]` is
/// guaranteed to satisfy all `preds` from `PGI1` zone-map bounds alone (zero page data I/O).
pub(crate) fn page_always_true_in_index(
    index: &PageIndex,
    page_idx: usize,
    data_type: &DataType,
    preds: &[EarlyPredicate],
) -> bool {
    let Some(entry) = index.pages.get(page_idx) else {
        return false;
    };
    let stats = page_entry_to_column_stats(entry, data_type);
    let unit = ColumnStatsUnit::from_stats(&stats, Some(u64::from(entry.num_rows)));
    eval_predicates_on_stats(preds, unit, data_type).is_always_true()
}
