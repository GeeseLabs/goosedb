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

use std::any::Any;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_parquet::endpoints::EndpointFold;
use goose_vector::ColumnEndpoints;
use goose_vector::CustomMorsel;
use goose_vector::RowVector;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::Vector;
use parquet::basic::Type as PhysicalType;

use crate::table_source::ParquetMorsel;

/// A complete partial state owns no file handles or prefetch tickets. The original
/// morsels remain usable if another row group declines the same aggregate list.
#[derive(Debug)]
pub(crate) struct FooterRow(pub(crate) RowVector);

impl CustomMorsel for FooterRow {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        1
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(0)
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(0)
    }
}

impl ParquetMorsel {
    pub(crate) fn footer_aggregate(
        &self,
        aggs: &[ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        if aggs.is_empty()
            || aggs.len() != partial_schema.len()
            || self.start_row_in_rg != 0
            || self.num_rows != self.rg_rows
            || self.delete_positions.is_some()
            || self.struct_leaf_paths.is_some()
            || !self.scan_filters.is_empty()
            || !self.runtime_filters.is_empty()
        {
            return None;
        }
        let meta = self
            .object_store
            .as_ref()
            .map(|ctx| ctx.file_metadata.as_ref())
            .or_else(|| self.local_metadata())?;
        let group = meta.row_groups().get(self.row_group_idx)?;
        let rows = u64::try_from(group.num_rows()).ok()?;
        if rows != self.rg_rows as u64 {
            return None;
        }

        let scalar = |spec: &ScanAggSpec| -> Option<ScalarValue> {
            let (slot, bound) = match (&spec.op, &spec.state_kind) {
                (ScanAggOp::CountStar, ScanAggStateKind::CountI64) => {
                    return Some(ScalarValue::Int64(group.num_rows()));
                }
                (ScanAggOp::CountCol { output_slot }, ScanAggStateKind::CountI64) => {
                    (*output_slot, None)
                }
                (
                    ScanAggOp::MinCol { output_slot } | ScanAggOp::MaxCol { output_slot },
                    ScanAggStateKind::MinMaxScalar { output_type },
                ) => (*output_slot, Some(output_type)),
                _ => return None,
            };
            let root = match &self.projection {
                Some(cols) => *cols.get(slot)?,
                None => slot,
            };
            let field = self.full_schema.fields.get(root)?;
            // Resolve physical ordinals, including in a file with unrelated nested roots.
            let schema = meta.file_metadata().schema_descr();
            let leaf =
                (root..schema.num_columns()).find(|&i| schema.get_column_root_idx(i) == root)?;
            let chunk = group.columns().get(leaf)?;
            let descr = chunk.column_descr();
            if descr.max_rep_level() != 0
                || descr.path().parts().len() != 1
                || chunk.num_values() != group.num_rows()
                || crate::parquet_reader::map_parquet_type(descr).ok()? != field.data_type
            {
                return None;
            }
            let stats = chunk.statistics()?;
            let Some(output_type) = bound else {
                let nulls = stats.null_count_opt()?;
                if descr.max_def_level() == 0 && nulls != 0 {
                    return None;
                }
                return Some(ScalarValue::Int64(rows.checked_sub(nulls)? as i64));
            };
            if *output_type != field.data_type {
                return None;
            }
            if matches!(
                descr.physical_type(),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
            ) && stats.null_count_opt() != Some(rows)
                && !(stats.min_is_exact() && stats.max_is_exact())
            {
                return None;
            }
            let mut fold = EndpointFold::new(output_type)?;
            let flags = self
                .exactness
                .as_ref()
                .and_then(|flags| flags.get(self.row_group_idx, leaf))
                .unwrap_or_default();
            if !fold.add(chunk, rows, meta.file_metadata().column_order(leaf), flags) {
                return None;
            }
            Some(match fold.finish()? {
                ColumnEndpoints::NoValue => ScalarValue::Null(output_type.clone()),
                ColumnEndpoints::Range { min, max } => {
                    if matches!(spec.op, ScanAggOp::MinCol { .. }) {
                        min
                    } else {
                        max
                    }
                }
            })
        };

        let mut columns = Vec::with_capacity(aggs.len());
        for (spec, field) in aggs.iter().zip(&partial_schema.fields) {
            let value = scalar(spec)?;
            if field.data_type != value.data_type() {
                return None;
            }
            columns.push(Vector::new_constant(value, 1));
        }
        Some(Arc::new(FooterRow(
            RowVector::new(partial_schema, columns).ok()?,
        )))
    }
}
