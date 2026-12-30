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

//! Grid and preview extraction for interactive workbench result views.

use std::borrow::Cow;

use goose_ir::ScalarValue;
use goose_vector::RowVector;

use crate::output::QueryOutput;
use crate::output::RenderOptions;
use crate::output::cell::Cell;
use crate::output::cell::OutputColumn;
use crate::output::cell::cell;
use crate::output::cell::cell_text_human;
use crate::output::cell::rows;
use crate::output::filter_tables;

pub(crate) struct PreviewGrid {
    pub(crate) columns: Vec<GridColumn>,
    pub(crate) head_rows: Vec<Vec<GridCell>>,
    pub(crate) tail_rows: Vec<Vec<GridCell>>,
    pub(crate) total_rows: usize,
}

#[derive(Clone, Debug)]
pub struct GridColumn {
    pub name: String,
    pub type_label: String,
    pub numeric: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GridCellKind {
    Null,
    Bool,
    Number,
    Variant,
    Text,
}

#[derive(Clone, Debug)]
pub struct GridCell {
    pub text: String,
    pub kind: GridCellKind,
}

fn filtered_columns_and_batches<'a>(
    output: &'a QueryOutput,
    options: &RenderOptions,
) -> (Vec<GridColumn>, Cow<'a, [RowVector]>, usize) {
    let batches = if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty())
    {
        Cow::Owned(filter_tables(&output.schema, &output.batches, pattern))
    } else {
        Cow::Borrowed(output.batches.as_slice())
    };
    let columns = output
        .schema
        .fields
        .iter()
        .map(|field| {
            let data_type = goose_control::catalog::format_data_type(&field.data_type);
            let col = OutputColumn::new(&field.name, &data_type);
            GridColumn {
                name: col.name,
                type_label: col.label,
                numeric: col.numeric,
            }
        })
        .collect();
    let total_rows = batches.iter().map(RowVector::active_rows).sum();
    (columns, batches, total_rows)
}

fn extract_row_cells(
    batch: &RowVector,
    row_idx: usize,
    null_str: &str,
    float_digits: Option<usize>,
    scratch: &mut String,
) -> Vec<GridCell> {
    let mut row_cells = Vec::with_capacity(batch.columns.len());
    for col in &batch.columns {
        let c = cell(col, row_idx);
        let kind = match &c {
            Cell::Null => GridCellKind::Null,
            Cell::Variant(_) => GridCellKind::Variant,
            Cell::Value(ScalarValue::Boolean(_)) => GridCellKind::Bool,
            Cell::Value(
                ScalarValue::Int8(_)
                | ScalarValue::Int16(_)
                | ScalarValue::Int32(_)
                | ScalarValue::Int64(_)
                | ScalarValue::UInt8(_)
                | ScalarValue::UInt16(_)
                | ScalarValue::UInt32(_)
                | ScalarValue::UInt64(_)
                | ScalarValue::Float32(_)
                | ScalarValue::Float64(_)
                | ScalarValue::Decimal128(..),
            ) => GridCellKind::Number,
            _ => GridCellKind::Text,
        };
        let text = cell_text_human(c, scratch, null_str, float_digits).to_owned();
        row_cells.push(GridCell { text, kind });
    }
    row_cells
}

impl QueryOutput {
    pub(crate) fn extract_grid(
        &self,
        options: &RenderOptions,
        max_rows: usize,
    ) -> (Vec<GridColumn>, Vec<Vec<GridCell>>, usize) {
        let (columns, batches, total_rows) = filtered_columns_and_batches(self, options);
        let limit = if max_rows == 0 {
            total_rows
        } else {
            total_rows.min(max_rows)
        };
        let mut grid_rows = Vec::with_capacity(limit.min(4096));
        let null_str = options.human_null();
        let mut scratch = String::new();
        'batches: for batch in batches.iter() {
            if batch.columns.len() != columns.len() {
                continue;
            }
            for row_idx in rows(batch) {
                if grid_rows.len() >= limit {
                    break 'batches;
                }
                grid_rows.push(extract_row_cells(
                    batch,
                    row_idx,
                    null_str,
                    options.float_digits,
                    &mut scratch,
                ));
            }
        }
        (columns, grid_rows, total_rows)
    }

    /// Extracts leading rows and (when `total_rows > max_rows`) trailing rows for compact inline
    /// previews with middle elision.
    pub(crate) fn extract_preview_grid(
        &self,
        options: &RenderOptions,
        max_rows: usize,
    ) -> PreviewGrid {
        let (columns, batches, total_rows) = filtered_columns_and_batches(self, options);
        if max_rows == 0 || total_rows <= max_rows {
            let mut head_rows = Vec::with_capacity(total_rows.min(4096));
            let null_str = options.human_null();
            let mut scratch = String::new();
            for batch in batches.iter() {
                if batch.columns.len() != columns.len() {
                    continue;
                }
                for row_idx in rows(batch) {
                    head_rows.push(extract_row_cells(
                        batch,
                        row_idx,
                        null_str,
                        options.float_digits,
                        &mut scratch,
                    ));
                }
            }
            return PreviewGrid {
                columns,
                head_rows,
                tail_rows: Vec::new(),
                total_rows,
            };
        }
        let tail_cap = (max_rows / 4).clamp(1, 5);
        let head_cap = max_rows.saturating_sub(tail_cap).max(1);
        let tail_start = total_rows.saturating_sub(tail_cap);
        let mut head_rows = Vec::with_capacity(head_cap);
        let mut tail_rows = Vec::with_capacity(tail_cap);
        let null_str = options.human_null();
        let mut scratch = String::new();
        let mut seen = 0usize;
        for batch in batches.iter() {
            if batch.columns.len() != columns.len() {
                continue;
            }
            let batch_len = batch.active_rows();
            if seen >= head_cap && seen + batch_len <= tail_start {
                seen += batch_len;
                continue;
            }
            for row_idx in rows(batch) {
                if seen < head_cap {
                    head_rows.push(extract_row_cells(
                        batch,
                        row_idx,
                        null_str,
                        options.float_digits,
                        &mut scratch,
                    ));
                } else if seen >= tail_start {
                    tail_rows.push(extract_row_cells(
                        batch,
                        row_idx,
                        null_str,
                        options.float_digits,
                        &mut scratch,
                    ));
                }
                seen += 1;
            }
        }
        PreviewGrid {
            columns,
            head_rows,
            tail_rows,
            total_rows,
        }
    }
}
