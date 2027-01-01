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
use std::sync::Arc;

use goose_function::predicate::EarlyPredicate;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::iceberg::reader::deletes::BoundEqualityDelete;
use crate::iceberg::reader::morsel::RowFilterMode;
use crate::parquet_decoder::eval_early_predicates;

/// Format-neutral Iceberg post-decode batch adapter shared by Parquet and `.goose` data files.
///
/// Applies position deletes / v3 deletion vectors / diff keep-sets, evaluates adapted scan and
/// runtime predicates, applies equality deletes, and materializes only the projected columns.
pub(crate) struct IcebergBatchAdapter<'a> {
    pub(crate) output_schema: &'a Arc<Schema>,
    pub(crate) projection: &'a [usize],
    pub(crate) row_filter: &'a RowFilterMode,
    pub(crate) predicates: &'a [(usize, Vec<EarlyPredicate>)],
    pub(crate) eq_deletes: &'a [BoundEqualityDelete],
    pub(crate) num_rows: usize,
    pub(crate) start_row: u64,
    /// When true, projected columns are loaded at full window width before compacting a sparse
    /// selection (required for Parquet tail splits whose page plans expect full-window reads).
    pub(crate) preload_before_compact: bool,
}

impl IcebergBatchAdapter<'_> {
    pub(crate) fn adapt(
        &self,
        mut load_columns: impl FnMut(
            &mut HashMap<usize, Vector>,
            &[usize],
            Option<&[u32]>,
        ) -> exn::Result<(), IoError>,
    ) -> exn::Result<Option<RowVector>, IoError> {
        if self.num_rows == 0 {
            return Ok(None);
        }

        // 1. Apply position deletes / v3 Roaring64 deletion vectors / diff keep-set first.
        let mut sel = self
            .row_filter
            .build_selectivity(self.num_rows, self.start_row);
        if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
            return Ok(None);
        }

        let mut loaded_cols: HashMap<usize, Vector> =
            HashMap::with_capacity(self.projection.len() + self.predicates.len());

        // 2. Evaluate scan filters and runtime filters on adapted columns.
        for (col_idx, preds) in self.predicates {
            load_columns(&mut loaded_cols, &[*col_idx], None)?;
            let vec = &loaded_cols[col_idx];
            let next_sel = eval_early_predicates(preds, vec, sel.as_ref())?;
            if next_sel.active_count() == 0 {
                return Ok(None);
            }
            sel = Some(next_sel);
        }

        // 3. Evaluate equality deletes on surviving rows.
        for bound in self.eq_deletes {
            load_columns(&mut loaded_cols, &bound.table_col_indices, None)?;
            let eq_vecs: Vec<_> = bound
                .table_col_indices
                .iter()
                .map(|ci| loaded_cols[ci].clone())
                .collect();
            if !bound.filter(&eq_vecs, self.num_rows, &mut sel)? {
                return Ok(None);
            }
        }

        // 4. Materialize projected output columns.
        let rows = sel.filter(|s| !s.is_all_selected()).map(|s| s.to_indices());
        if let Some(rows) = &rows {
            if self.preload_before_compact {
                load_columns(&mut loaded_cols, self.projection, None)?;
            }
            loaded_cols.retain(|ci, _| self.projection.contains(ci));
            for col in loaded_cols.values_mut() {
                *col = col.take(rows);
            }
        }
        load_columns(&mut loaded_cols, self.projection, rows.as_deref())?;
        let out_cols = self
            .projection
            .iter()
            .map(|ci| loaded_cols[ci].clone())
            .collect();
        RowVector::new_with_rows(
            Arc::clone(self.output_schema),
            out_cols,
            rows.as_ref().map_or(self.num_rows, Vec::len),
        )
        .map(Some)
        .map_err(IoError::from_vector)
    }
}
