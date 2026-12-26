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

//! Resident-metadata costing, row-count estimation, and manifest column statistics for
//! [`super::IcebergTableSource`].

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use serde_json::Value;

use super::CachedIcebergFooter;
use super::FileOrigin;
use super::IcebergTableSource;
use super::TrackedFile;
use super::deletes;
use super::eq_delete_applies;
use super::evolution;
use super::evolution::FileColumnSource;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::local_iceberg_path;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::table_source::TableSource;

/// Iceberg stores column sizes under primitive field IDs, including list elements
/// and map keys and values. An incomplete type cannot establish the set of leaves.
fn collect_leaf_ids(id: i32, ty: &Value, ids: &mut HashSet<i32>) -> Option<()> {
    let field_id = |v: &Value| i32::try_from(v.as_i64()?).ok();
    if ty.is_string() {
        ids.insert(id);
    } else {
        match ty.get("type")?.as_str()? {
            "struct" => {
                for field in ty.get("fields")?.as_array()? {
                    collect_leaf_ids(field_id(&field["id"])?, &field["type"], ids)?;
                }
            }
            "list" => collect_leaf_ids(field_id(&ty["element-id"])?, &ty["element"], ids)?,
            "map" => {
                collect_leaf_ids(field_id(&ty["key-id"])?, &ty["key"], ids)?;
                collect_leaf_ids(field_id(&ty["value-id"])?, &ty["value"], ids)?;
            }
            _ => return None,
        }
    }
    Some(())
}

#[derive(Default)]
struct ResidentEqDeleteIndex {
    global: Vec<TrackedFile>,
    by_spec_partition: HashMap<deletes::PartitionBucketKey, Vec<TrackedFile>>,
}

impl ResidentEqDeleteIndex {
    fn is_empty(&self) -> bool {
        self.global.is_empty() && self.by_spec_partition.is_empty()
    }
}

impl IcebergTableSource {
    /// Only surviving manifests need to be resident. Never trigger lazy loading for costing.
    fn resident_data_bytes(
        &self,
        filters: &[Expr],
        mut file_bytes: impl FnMut(&TrackedFile, &FileOrigin) -> Option<u64>,
    ) -> Option<u64> {
        let manifests = self.manifest_cache.read();
        let mut bytes = 0u64;
        for &idx in &self.data_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            for (tracked, origin) in &manifests.get(&idx)?.data {
                if filters.is_empty() || !self.is_data_file_pruned(tracked, filters) {
                    bytes = bytes.checked_add(file_bytes(tracked, origin)?)?;
                }
            }
        }
        Some(bytes)
    }

    fn snapshot_schema(&self, snapshot_id: i64) -> Option<&IcebergSchema> {
        let schema_id = self
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == snapshot_id)?
            .schema_id?;
        self.all_schemas.iter().find(|s| s.schema_id == schema_id)
    }

    fn snapshot_leaf_ids(&self, snapshot_id: i64) -> Option<HashSet<i32>> {
        let schema = self.snapshot_schema(snapshot_id)?;
        let mut ids = HashSet::new();
        for field in &schema.fields {
            collect_leaf_ids(field.id, &field.field_type, &mut ids)?;
        }
        Some(ids)
    }

    /// Collect resident equality-delete entries from surviving delete and legacy data manifests,
    /// indexed by partition bucket and sorted by sequence number for O(log M) lookup per file.
    /// Returns `None` if equality deletes may exist and any surviving delete manifest is not
    /// cached in memory or any resident equality delete lacks `equality_ids` (zero I/O).
    fn resident_eq_deletes(&self, filters: &[Expr]) -> Option<ResidentEqDeleteIndex> {
        if self
            .active_snapshot_summary
            .get("total-equality-deletes")
            .is_some_and(|s| s == "0")
        {
            return Some(ResidentEqDeleteIndex::default());
        }
        let manifests = self.manifest_cache.read();
        let mut all = Vec::new();
        for &idx in &self.delete_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            all.extend(manifests.get(&idx)?.eq_deletes.iter().cloned());
        }
        for &idx in &self.data_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            if let Some(parsed) = manifests.get(&idx) {
                all.extend(parsed.eq_deletes.iter().cloned());
            }
        }
        let mut index = ResidentEqDeleteIndex::default();
        for delete in all {
            if delete.file.equality_ids.is_empty() {
                return None;
            }
            if delete.file.record_count == 0 {
                continue;
            }
            let is_unpartitioned = delete.legacy_mixed_manifest
                || self
                    .partition_specs
                    .get(&delete.spec_id)
                    .is_some_and(|spec| spec.fields.is_empty());
            if is_unpartitioned {
                index.global.push(delete);
            } else {
                let key = deletes::partition_bucket_key(delete.spec_id, &delete.file.partition);
                index.by_spec_partition.entry(key).or_default().push(delete);
            }
        }
        index.global.sort_unstable_by_key(|d| d.sequence_number);
        for bucket in index.by_spec_partition.values_mut() {
            bucket.sort_unstable_by_key(|d| d.sequence_number);
        }
        Some(index)
    }

    /// Local path resolution normally probes the filesystem for relocated tables.
    /// Use only the declared location here and treat a cache miss as unknown.
    fn resident_footer(&self, raw: &str) -> Option<Arc<CachedIcebergFooter>> {
        let path = local_iceberg_path(raw);
        let key = if path.is_absolute() {
            path.to_string_lossy().into_owned()
        } else {
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), raw)
        };
        self.footer_cache.read().get(&key)
    }

    /// Live data-file rows bound the surviving rows even when the snapshot has deletes.
    /// Use complete manifest-list counts or the already loaded files without opening objects.
    pub(super) fn manifest_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        let from_list = self
            .data_manifest_indices
            .iter()
            .try_fold(0_u64, |sum, &idx| {
                let manifest = &self.manifest_list[idx];
                sum.checked_add(u64::try_from(manifest.added_rows_count?).ok()?)?
                    .checked_add(u64::try_from(manifest.existing_rows_count?).ok()?)
            });
        if let Some(limit) = from_list {
            return Some(goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            });
        }
        let guard = self.all_data_files.read();
        guard
            .as_ref()
            .and_then(|files| {
                files.iter().try_fold(0_u64, |n, f| {
                    n.checked_add(u64::try_from(f.record_count).ok()?)
                })
            })
            .map(|limit| goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergDataFiles,
            })
    }

    pub(crate) fn manifest_column_stats<'a>(
        &self,
        index: usize,
        files: impl Iterator<Item = &'a DataFileEntry>,
    ) -> Option<goose_ir::ColumnStatistics> {
        // File bounds use the stored type. Evolved and subset scans cannot inherit them.
        if self.all_schemas.len() != 1 || self.allowed_keys.is_some() {
            return None;
        }
        let field = self.ice_fields.get(index)?;
        if matches!(
            field.id,
            crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID
                | crate::iceberg::writer::POS_DELETE_POS_FIELD_ID
        ) {
            return None;
        }
        let ty = &self.schema.field(index).data_type;
        let decode = |bytes: &Vec<u8>| {
            if let Some(bits) = ty.integer_bits()
                && bytes.len() != (bits / 8) as usize
            {
                return None;
            }
            field.decode_bound(bytes, ty)
        };
        goose_function::stats::planning_stats(files.map(|file| {
            let min = file.lower_bounds.get(&field.id).and_then(decode);
            let max = file.upper_bounds.get(&field.id).and_then(decode);
            let nulls = file.null_value_counts.get(&field.id).copied();
            let nans = file.nan_value_counts.get(&field.id).copied();
            // Reject inconsistent metrics before aggregation could hide a reversed
            // pair or mistake an integer file for an all-NaN file.
            if ty.is_integer()
                && (min
                    .as_ref()
                    .zip(max.as_ref())
                    .is_some_and(|(lo, hi)| lo > hi)
                    || nulls.is_some_and(|n| !(0..=file.record_count).contains(&n))
                    || nans.is_some_and(|n| n != 0))
            {
                return None;
            }
            Some((
                u64::try_from(file.record_count).ok()?,
                ColumnStats {
                    min,
                    max,
                    nan_count: nans.and_then(|n| u64::try_from(n).ok()),
                    null_count: nulls.and_then(|n| u64::try_from(n).ok()),
                },
            ))
        }))
    }
}

impl IcebergTableSource {
    pub(super) fn estimated_size_bytes_impl(&self) -> Option<u64> {
        if let Some(sz) = self
            .active_snapshot_summary
            .get("total-files-size")
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(sz);
        }
        if self.data_manifest_indices.is_empty() {
            return Some(0);
        }
        let guard = self.all_data_files.read();
        guard.as_ref().map(|files| {
            files
                .iter()
                .map(|f| f.file_size_in_bytes.max(0) as u64)
                .fold(0, u64::saturating_add)
        })
    }

    pub(super) fn estimated_scan_input_bytes_impl(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let mut columns =
            projection.map_or_else(|| (0..self.schema.len()).collect(), <[usize]>::to_vec);
        if projection.is_some() && !filters.is_empty() {
            let predicates =
                crate::parquet_reader::collect_table_early_predicates(&self.schema, &[], filters);
            columns.extend(predicates.into_iter().map(|(index, _)| index));
        }
        let mut base_ids = HashSet::new();
        let mut nested_root_ids = Vec::new();
        let multi_schema = self.all_schemas.len() > 1;
        for index in columns {
            let field = self.ice_fields.get(index)?;
            if multi_schema && !field.field_type.is_string() {
                if !nested_root_ids.contains(&field.id) {
                    nested_root_ids.push(field.id);
                }
            } else {
                collect_leaf_ids(field.id, &field.field_type, &mut base_ids)?;
            }
        }
        let resident_eq_deletes = self.resident_eq_deletes(filters)?;

        let mut snapshot_leaves = HashMap::new();
        self.resident_data_bytes(filters, |tracked, origin| {
            let file = &tracked.file;
            if projection.is_none()
                && IcebergDataFormat::of_manifest(&file.file_format)
                    == Some(IcebergDataFormat::Goose)
            {
                return u64::try_from(file.file_size_in_bytes).ok();
            }
            let mut file_ids: Option<HashSet<i32>> = None;
            if !nested_root_ids.is_empty() {
                // Execution maps a projected nested root to all of its physical leaves in
                // the file, including subfields dropped in later schemas.
                let orig_schema = self.snapshot_schema(origin.snapshot_id?)?;
                let ids = file_ids.get_or_insert_with(|| base_ids.clone());
                for &root_id in &nested_root_ids {
                    if let Some(orig_field) = orig_schema.fields.iter().find(|f| f.id == root_id) {
                        collect_leaf_ids(orig_field.id, &orig_field.field_type, ids)?;
                    }
                }
            }
            if !resident_eq_deletes.is_empty() {
                let mut add_matching = |slice: &[TrackedFile]| {
                    let start =
                        slice.partition_point(|d| d.sequence_number <= tracked.sequence_number);
                    for delete in &slice[start..] {
                        if eq_delete_applies(delete, tracked, &self.partition_specs) {
                            let ids = file_ids.get_or_insert_with(|| base_ids.clone());
                            ids.extend(delete.file.equality_ids.iter().copied());
                        }
                    }
                };
                add_matching(&resident_eq_deletes.global);
                if !resident_eq_deletes.by_spec_partition.is_empty() {
                    let key =
                        deletes::partition_bucket_key(tracked.spec_id, &tracked.file.partition);
                    if let Some(bucket) = resident_eq_deletes.by_spec_partition.get(&key) {
                        add_matching(bucket);
                    }
                }
            }
            let ids = file_ids.as_ref().unwrap_or(&base_ids);
            ids.iter().try_fold(0u64, |bytes, id| {
                if let Some(&size) = file.column_sizes.get(id) {
                    return bytes.checked_add(u64::try_from(size).ok()?);
                }
                // Missing metrics are not evidence of absence. Only the file's original
                // schema can establish that this leaf was added later.
                let snapshot = origin.snapshot_id?;
                let leaves = snapshot_leaves
                    .entry(snapshot)
                    .or_insert_with(|| self.snapshot_leaf_ids(snapshot))
                    .as_ref()?;
                (!leaves.contains(id)
                    && !file.value_counts.contains_key(id)
                    && !file.null_value_counts.contains_key(id)
                    && !file.lower_bounds.contains_key(id)
                    && !file.upper_bounds.contains_key(id))
                .then_some(bytes)
            })
        })
    }

    pub(super) fn estimated_decoded_column_bytes_impl(&self, index: usize) -> Option<u64> {
        let field = self.schema.fields.get(index)?;
        if !field.data_type.is_variable_width() {
            return self
                .estimated_row_count()?
                .costing_value()
                .checked_mul(field.data_type.nominal_byte_width() as u64);
        }
        if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
            return None;
        }
        let projected = self.schema.project(&[index]).ok()?;
        let ice_field = std::slice::from_ref(self.ice_fields.get(index)?);
        self.resident_data_bytes(&[], |tracked, origin| {
            let footer = self.resident_footer(&tracked.file.file_path)?;
            let meta = &footer.metadata;
            let (mapping, _) = evolution::build_file_column_mapping(
                meta,
                &projected,
                ice_field,
                self.name_mapping.as_deref(),
                &tracked.file,
                self.partition_specs.get(&tracked.spec_id),
                origin.lineage,
            )
            .ok()?;
            let rows = u64::try_from(meta.file_metadata().num_rows()).ok()?;
            let slots = rows.checked_mul(16)?;
            let leaf = match mapping.first()? {
                FileColumnSource::Direct { file_col_idx } => *file_col_idx,
                FileColumnSource::Constant(ScalarValue::Null(_)) => return Some(slots),
                FileColumnSource::Constant(ScalarValue::Utf8(s)) => {
                    return slots.checked_add(rows.checked_mul(s.len() as u64)?);
                }
                FileColumnSource::Constant(ScalarValue::Binary(b)) => {
                    return slots.checked_add(rows.checked_mul(b.len() as u64)?);
                }
                _ => return None,
            };
            meta.row_groups().iter().try_fold(slots, |bytes, group| {
                let payload = group.column(leaf).unencoded_byte_array_data_bytes()?;
                bytes.checked_add(u64::try_from(payload).ok()?)
            })
        })
    }
}
