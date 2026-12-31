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

//! Engine `ColumnStats` projections over `goose_format::catalog` summaries and chunk stats.

use exn::Result;
use goose_format::catalog::ColumnChunkStats;
use goose_format::catalog::ColumnChunkView;
use goose_format::catalog::MergedColumnSummary;
use goose_format::catalog::summarize_raw_columns;
use goose_format::schema::GooseSchema;
use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::Field;

use crate::IoError;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::schema::format_scalar_to_ir;
use crate::goose_db::codec::schema::goose_field_from_ir;

/// `(field_id, storage_bytes, bounds and null count)` of each column of a table.
pub(crate) type ColumnSummaries = Vec<(u32, u64, ColumnStats)>;

fn into_column_stats(raw: ColumnChunkStats) -> ColumnStats {
    ColumnStats {
        min: raw.min.map(format_scalar_to_ir),
        max: raw.max.map(format_scalar_to_ir),
        null_count: raw.null_count,
        nan_count: raw.nan_count,
    }
}

/// Extension methods projecting format-native chunk stats into
/// `goose_function::stats::ColumnStats`.
pub trait ColumnViewStatsExt {
    /// Zone-map bounds for a column of `data_type`. Bounds of another type, NaN bounds and
    /// `min > max` are rejected so pruning never compares a literal with a misread bound.
    fn stats(&self, data_type: &DataType) -> Result<ColumnStats, IoError>;
}

impl ColumnViewStatsExt for ColumnChunkView<'_> {
    fn stats(&self, data_type: &DataType) -> Result<ColumnStats, IoError> {
        let field = goose_field_from_ir(1, &Field::new("", data_type.clone(), true));
        self.chunk_stats(&field).into_io().map(into_column_stats)
    }
}

/// File-level statistics of each column, keyed by the field ID the writer stored:
/// `(field_id, storage_bytes, bounds and null count)`.
pub fn summarize_columns(
    schema: &GooseSchema,
    summaries: &[MergedColumnSummary],
) -> ColumnSummaries {
    summarize_raw_columns(schema, summaries)
        .into_iter()
        .map(|(id, bytes, raw)| (id, bytes, into_column_stats(raw)))
        .collect()
}
