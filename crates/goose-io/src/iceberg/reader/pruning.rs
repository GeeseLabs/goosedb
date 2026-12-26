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

//! Manifest/partition/file-stats pruning and delete-to-data path matching for
//! [`super::IcebergTableSource`].

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_filters;
use goose_ir::Expr;
use goose_ir::PartitionTransform as Transform;
use goose_ir::ScalarValue;
use parking_lot::RwLock;

use super::IcebergTableSource;
use super::ParsedManifest;
use super::TrackedFile;
use super::deletes::CanonicalPartitionValue as PartitionValue;
use super::live_entries;
use super::partition::PartitionPruner;
use crate::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::stored_type::StoredType;
use crate::table_source::ScanPlanStats;

pub(super) struct SurvivingDataEntry<'a> {
    pub(super) file_key: String,
    pub(super) tracked: &'a TrackedFile,
    pub(super) lineage: (Option<i64>, i64),
}

pub(super) struct PrunedManifestScan<'a> {
    pub(super) surviving: Vec<SurvivingDataEntry<'a>>,
    pub(super) legacy_pos_deletes: Vec<TrackedFile>,
    pub(super) legacy_eq_deletes: Vec<TrackedFile>,
}

impl IcebergTableSource {
    pub(super) fn is_data_file_pruned(&self, tracked: &TrackedFile, zone_filters: &[Expr]) -> bool {
        let part_spec = self.partition_specs.get(&tracked.spec_id);
        let file_stats = self.build_data_file_stats(&tracked.file);
        can_prune_with_filters(zone_filters, &self.schema, &file_stats)
            || part_spec.is_some_and(|spec| {
                self.can_prune_data_partition(&tracked.file, spec, zone_filters)
            })
    }

    pub(crate) fn can_prune_manifest(
        &self,
        manifest: &ManifestListEntry,
        zone_filters: &[Expr],
    ) -> bool {
        if zone_filters.is_empty() {
            return false;
        }
        let (Some(summaries), Some(spec)) = (
            manifest.partitions.as_ref(),
            self.partition_specs.get(&manifest.partition_spec_id),
        ) else {
            return false;
        };
        if summaries.len() != spec.fields.len() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema).with_fields(&self.ice_fields);
        for (field, summary) in spec.fields.iter().zip(summaries) {
            if let (Some(&column), Some(transform)) = (
                field
                    .single_source_id()
                    .and_then(|id| self.id_to_col_idx.get(&id)),
                Transform::parse(&field.transform),
            ) {
                pruner.add_summary(column, transform, summary);
            }
        }
        pruner.can_prune(zone_filters)
    }

    pub(super) fn can_prune_data_manifest(
        &self,
        manifest: &ManifestListEntry,
        filters: &[Expr],
    ) -> bool {
        // Guard against legacy mixed `content == 0` manifests that may embed deletes with unset
        // partition tuples (`contains_null` or missing partition summaries) when the snapshot may
        // contain delete files.
        let snapshot_may_have_deletes = self
            .active_snapshot_summary
            .get("total-delete-files")
            .is_none_or(|s| s != "0");
        let may_carry_legacy_deletes = snapshot_may_have_deletes
            && manifest
                .partitions
                .as_ref()
                .is_none_or(|ps| ps.is_empty() || ps.iter().any(|p| p.contains_null));
        !may_carry_legacy_deletes && self.can_prune_manifest(manifest, filters)
    }

    // Legacy writers could mix deletes into data manifests. A list count is usable
    // only when separate delete manifests account for all live deletes.
    pub(super) fn data_manifests_may_mix_deletes(&self) -> bool {
        let Some(deletes) = self
            .active_snapshot_summary
            .get("total-delete-files")
            .and_then(|s| s.parse::<usize>().ok())
        else {
            return true;
        };
        self.listed_delete_file_count() != Some(deletes)
    }

    pub(super) fn live_data_file_count(&self, idx: usize, may_mix_deletes: bool) -> Option<usize> {
        if let Some(parsed) = self.manifest_cache.read().get(&idx) {
            return Some(parsed.data.len());
        }
        let count = live_entries(&self.manifest_list[idx])?;
        (count == 0 || !may_mix_deletes).then_some(count)
    }

    pub(super) fn prune_data_manifests(
        &self,
        zone_filters: &[Expr],
        has_empty_rf: bool,
        owned: Option<&HashSet<String>>,
    ) -> exn::Result<(Vec<Arc<ParsedManifest>>, ScanPlanStats), IoError> {
        let mut surviving_manifests = Vec::new();
        // A worker's assignment already excludes every file pruned by the shared listing.
        let mut stats = match owned {
            Some(files) => ScanPlanStats {
                total_files: files.len(),
                ..Default::default()
            },
            None => self.pre_pruned.clone(),
        };
        let may_mix_deletes = owned.is_none() && self.data_manifests_may_mix_deletes();
        for &m_idx in &self.data_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if has_empty_rf || self.can_prune_data_manifest(manifest, zone_filters) {
                if owned.is_none() {
                    match self.live_data_file_count(m_idx, may_mix_deletes) {
                        Some(count) => stats.total_files += count,
                        None => stats.file_counts_incomplete = true,
                    }
                }
                continue;
            }
            let parsed = self.load_manifest_cached(m_idx)?;
            if owned.is_none() {
                stats.total_files += parsed.data.len();
            }
            surviving_manifests.push(parsed);
        }
        Ok((surviving_manifests, stats))
    }

    pub(super) fn collect_surviving_data_entries<'a>(
        &self,
        surviving_manifests: &'a [Arc<ParsedManifest>],
        zone_filters: &[Expr],
        owned: Option<&HashSet<String>>,
        stats: &mut ScanPlanStats,
    ) -> exn::Result<PrunedManifestScan<'a>, IoError> {
        let mut surviving = Vec::new();
        let mut legacy_pos_deletes = Vec::new();
        let mut legacy_eq_deletes = Vec::new();
        let mut seen_data_keys = HashSet::new();

        for parsed in surviving_manifests {
            legacy_pos_deletes.extend(parsed.pos_deletes.iter().cloned());
            legacy_eq_deletes.extend(parsed.eq_deletes.iter().cloned());
            for (tracked, origin) in &parsed.data {
                if owned.is_some_and(|files| !files.contains(&tracked.file.file_path)) {
                    continue;
                }
                let file_key = self.data_file_key(&tracked.file.file_path);
                if !seen_data_keys.insert(file_key.clone()) {
                    return Err(exn::Exn::new(IoError::internal(
                        "Iceberg snapshot lists a data file more than once",
                    )));
                }
                if self.is_data_file_pruned(tracked, zone_filters) {
                    continue;
                }
                surviving.push(SurvivingDataEntry {
                    file_key,
                    tracked,
                    lineage: origin.lineage,
                });
            }
        }

        // Count files before row-group pruning. An empty runtime filter may
        // reject every owned file without visiting its individual manifest entry.
        stats.pruned_files = stats.total_files - surviving.len();
        Ok(PrunedManifestScan {
            surviving,
            legacy_pos_deletes,
            legacy_eq_deletes,
        })
    }

    pub(super) fn can_prune_data_partition(
        &self,
        file: &DataFileEntry,
        spec: &PartitionSpec,
        filters: &[Expr],
    ) -> bool {
        if filters.is_empty() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema).with_fields(&self.ice_fields);
        for field in &spec.fields {
            if let (Some(&column), Some(transform), Some(value)) = (
                field
                    .single_source_id()
                    .and_then(|id| self.id_to_col_idx.get(&id)),
                Transform::parse(&field.transform),
                file.partition.get(&field.name),
            ) {
                pruner.add_file(column, transform, value.as_ref());
            }
        }
        pruner.can_prune(filters)
    }

    pub(super) fn build_data_file_stats(&self, df: &DataFileEntry) -> Vec<Option<ColumnStats>> {
        let mut out = vec![None; self.schema.len()];

        for (&field_id, &col_idx) in &self.id_to_col_idx {
            if matches!(
                field_id,
                crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID
                    | crate::iceberg::writer::POS_DELETE_POS_FIELD_ID
            ) {
                continue;
            }
            let dt = &self.schema.field(col_idx).data_type;
            let decode = |bounds: &HashMap<i32, Vec<u8>>| {
                self.ice_fields[col_idx].decode_bound(bounds.get(&field_id)?, dt)
            };
            let (mut min, mut max) = (decode(&df.lower_bounds), decode(&df.upper_bounds));
            // Some writers order UUID bounds as signed integers. Reversed bounds prove nothing.
            if self.ice_fields[col_idx].stored_type() == Some(StoredType::Uuid)
                && let (Some(lo), Some(hi)) = (&min, &max)
                && lo > hi
            {
                (min, max) = (None, None);
            }
            let null_count = df
                .null_value_counts
                .get(&field_id)
                .map(|&c| c.max(0) as u64);
            let nan_count = df
                .nan_value_counts
                .get(&field_id)
                .and_then(|&n| u64::try_from(n).ok());
            if min.is_some() || max.is_some() || null_count.is_some() || nan_count.is_some() {
                out[col_idx] = Some(ColumnStats {
                    min,
                    max,
                    null_count,
                    nan_count,
                });
            }
        }

        out
    }
}

pub(crate) fn pos_delete_applies(delete: &TrackedFile, data: &TrackedFile) -> bool {
    data.sequence_number <= delete.sequence_number
        && data.spec_id == delete.spec_id
        && (delete.legacy_mixed_manifest
            || same_partition(&data.file.partition, &delete.file.partition))
}

pub(crate) fn eq_delete_applies(
    delete: &TrackedFile,
    data: &TrackedFile,
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> bool {
    // Per Iceberg spec: equality deletes apply strictly to older data files (`data.seq <
    // delete.seq`).
    if data.sequence_number >= delete.sequence_number {
        return false;
    }
    // A spec whose fields all use the `void` transform records no partition, so its deletes
    // are global just like those of a spec without fields.
    let delete_unpartitioned = partition_specs.get(&delete.spec_id).is_none_or(|spec| {
        spec.fields
            .iter()
            .all(|field| field.transform.eq_ignore_ascii_case("void"))
    });
    if delete_unpartitioned {
        return true;
    }
    data.spec_id == delete.spec_id && same_partition(&data.file.partition, &delete.file.partition)
}

/// Manifests written before and after a source column's type promotion record the same
/// partition value in the old and the promoted type. Compare those values in the wider type.
fn same_partition(
    a: &HashMap<String, Option<ScalarValue>>,
    b: &HashMap<String, Option<ScalarValue>>,
) -> bool {
    a.len() == b.len()
        && a.iter().all(|(name, x)| {
            b.get(name).is_some_and(|y| match x {
                Some(
                    ScalarValue::Int32(_)
                    | ScalarValue::Int64(_)
                    | ScalarValue::Float32(_)
                    | ScalarValue::Float64(_),
                ) => PartitionValue::from_opt_scalar(x) == PartitionValue::from_opt_scalar(y),
                _ => x == y,
            })
        })
}

pub(crate) fn data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> PathBuf {
    let path = resolve_iceberg_path_with_location(table_dir, table_location, location);
    path.canonicalize().unwrap_or(path)
}

pub(crate) fn normalize_data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> String {
    let resolved = resolve_iceberg_location(table_dir, table_location, location);
    if crate::is_remote_uri(&resolved) {
        return resolved;
    }
    let path = PathBuf::from(&resolved);
    path.canonicalize()
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

/// Resolved directories of one table source's local data files. Resolving a path walks each
/// of its components; a file that is not a symbolic link resolves to its resolved directory
/// joined with its name, so a scan resolves each directory once and checks each file once.
#[derive(Default)]
pub(super) struct ResolvedDirs(RwLock<HashMap<PathBuf, Option<PathBuf>>>);

impl ResolvedDirs {
    /// The resolved form of an absolute `path` whose last component is an existing entry
    /// other than a symbolic link, or `None` when only a full resolution decides it.
    fn resolve(&self, path: &Path) -> Option<PathBuf> {
        let (dir, name) = (path.parent()?, path.file_name()?);
        if !path.is_absolute()
            || std::fs::symlink_metadata(path)
                .ok()?
                .file_type()
                .is_symlink()
        {
            return None;
        }
        let cached = self.0.read().get(dir).cloned();
        let resolved = match cached {
            Some(resolved) => resolved,
            None => {
                let resolved = dir.canonicalize().ok();
                self.0.write().insert(dir.to_path_buf(), resolved.clone());
                resolved
            }
        };
        Some(resolved?.join(name))
    }
}

impl IcebergTableSource {
    /// [`normalize_data_file_key`] of `location`, resolving each directory once per source.
    pub(super) fn data_file_key(&self, location: &str) -> String {
        let resolved =
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), location);
        if crate::is_remote_uri(&resolved) {
            return resolved;
        }
        let path = PathBuf::from(&resolved);
        self.resolved_dirs
            .resolve(&path)
            .unwrap_or_else(|| path.canonicalize().unwrap_or(path))
            .to_string_lossy()
            .into_owned()
    }
}
