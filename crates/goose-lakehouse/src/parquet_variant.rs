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

//! Iceberg schema-evolution extension over [`goose_io::parquet_variant`].

use std::collections::HashMap;
use std::sync::Arc;

pub(crate) use goose_io::parquet_variant::has_nested_parquet_fields;
pub(crate) use goose_io::parquet_variant::root_leaf_ranges;
pub(crate) use goose_io::parquet_variant::serde_json_to_variant_value;
pub(crate) use goose_io::parquet_variant::top_level_parquet_schema_lenient;
use goose_ir::Schema;
use goose_vector::RowVector;
use parquet::file::metadata::ParquetMetaData;

use crate::IoError;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::reader::variant_evolution;
use crate::iceberg::reader::variant_evolution::EvolvedField;
use crate::table_source::ParquetMorsel;

#[derive(Debug, Default, Clone)]
pub struct ArrowScanCache {
    pub inner: goose_io::parquet_variant::ArrowScanCache,
    pub(crate) iceberg_fields: HashMap<usize, Arc<EvolvedField>>,
}

impl ArrowScanCache {
    pub fn select_iceberg_children(
        &mut self,
        metadata: &ParquetMetaData,
        root: usize,
        leaf_start: usize,
        selected: &IcebergField,
        names: Option<&Arc<HashMap<String, i32>>>,
    ) -> exn::Result<Vec<usize>, IoError> {
        let schema = self.inner.schema(metadata)?;
        let field = EvolvedField {
            logical: selected.clone(),
            names: names.map(Arc::clone),
            leaf_start,
        };
        let (layout, leaves) = field.plan(&schema, root)?;
        self.inner.set_projection(root, layout, leaves.clone());
        self.iceberg_fields.insert(root, Arc::new(field));
        Ok(leaves)
    }

    pub fn projected_iceberg(
        &self,
        meta: &ParquetMetaData,
        paths: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Self> {
        let mut cache = self.clone();
        for (root, paths) in paths {
            let source = self.iceberg_fields.get(root)?;
            let mut field = source.logical.clone();
            let paths = paths.iter().map(Vec::as_slice).collect::<Vec<_>>();
            variant_evolution::project_struct(&mut field.ty, &paths);
            cache
                .select_iceberg_children(
                    meta,
                    *root,
                    source.leaf_start,
                    &field,
                    source.names.as_ref(),
                )
                .ok()?;
        }
        Some(cache)
    }
}

pub(crate) fn read_arrow_rows(
    morsel: &ParquetMorsel,
    metadata: &ParquetMetaData,
    cache: Option<&ArrowScanCache>,
    proj_indices: &[usize],
    proj_schema: &Arc<Schema>,
    batch_size: usize,
    selected: Option<&[u32]>,
) -> exn::Result<Vec<RowVector>, IoError> {
    goose_io::parquet_variant::read_arrow_rows(
        morsel,
        metadata,
        cache.map(|c| &c.inner),
        proj_indices,
        proj_schema,
        batch_size,
        selected,
    )
}
