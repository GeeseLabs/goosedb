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

//! Distributed stage-scan serialization and reconstruction for
//! [`crate::iceberg::reader::IcebergTableSource`].

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use goose_ir::Expr;
use goose_ir::Schema;
use parking_lot::RwLock;

use crate::IoError;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::reader::FileOrigin;
use crate::iceberg::reader::GooseFileCache;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::LazyDeleteCache;
use crate::iceberg::reader::ParquetFooterCache;
use crate::iceberg::reader::ParsedManifest;
use crate::iceberg::reader::PrunedManifestScan;
use crate::iceberg::reader::ResolvedDirs;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::deletes;
use crate::iceberg::reader::pos_delete_applies;
use crate::object_store::ObjectStore;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::stage_scan::IcebergStageDataEntry;
use crate::stage_scan::IcebergStageScan;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::WireTrackedFile;
use crate::stage_scan::encode_io_stage_scan;
use crate::table_source::ScanPlanStats;

impl IcebergTableSource {
    pub(crate) fn from_stage_scan(
        name: &str,
        schema: Schema,
        scan: crate::stage_scan::IcebergStageScan,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::from_stage_scan_for_host(host, io, name, schema, scan, credentials)
    }

    pub(crate) fn from_stage_scan_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: &str,
        schema: Schema,
        scan: crate::stage_scan::IcebergStageScan,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let check_file = |raw: &str| {
            resolve_checked_iceberg_location(
                Path::new(&scan.table_dir),
                Some(&scan.table_location),
                raw,
                credentials.location_policy(),
            )
            .map(|_| ())
        };
        credentials
            .location_policy()
            .check_read_path(&scan.table_location)?;
        let mut id_to_col_idx = HashMap::with_capacity(scan.ice_fields.len());
        for (idx, f) in scan.ice_fields.iter().enumerate() {
            id_to_col_idx.insert(f.id, idx);
        }
        let name_mapping: Option<Arc<HashMap<String, i32>>> = scan
            .name_mapping
            .map(|entries| Arc::new(entries.into_iter().collect()));
        let partition_specs: HashMap<i32, PartitionSpec> =
            scan.partition_specs.into_iter().collect();

        let mut data = Vec::with_capacity(scan.surviving_data.len());
        let mut total_records = Some(0i64);
        let mut total_bytes = 0i64;
        let mut first_remote: Option<String> =
            crate::is_remote_uri(&scan.table_location).then(|| scan.table_location.clone());
        for entry in scan.surviving_data {
            let tracked = entry.tracked.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            total_records = total_records.and_then(|sum| {
                let count = tracked.file.record_count;
                if count < 0 {
                    None
                } else {
                    sum.checked_add(count)
                }
            });
            total_bytes = total_bytes.saturating_add(tracked.file.file_size_in_bytes.max(0));
            let origin = FileOrigin {
                snapshot_id: None,
                lineage: (entry.first_row_id, entry.sequence_number),
            };
            data.push((tracked, origin));
        }
        let mut pos_deletes = Vec::with_capacity(scan.applicable_pos_deletes.len());
        for d in scan.applicable_pos_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            pos_deletes.push(tracked);
        }
        let mut eq_deletes = Vec::with_capacity(scan.applicable_eq_deletes.len());
        for d in scan.applicable_eq_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            eq_deletes.push(tracked);
        }

        let store: Option<Arc<dyn ObjectStore>> = if data.is_empty() {
            None
        } else if let Some(remote) = first_remote {
            Some(crate::open_store_for_location(
                &remote,
                credentials.clone(),
            )?)
        } else {
            // Local Iceberg data files read directly via OS page cache / pread;
            // never duplicate local filesystem files into the remote object disk cache.
            None
        };

        let mut active_snapshot_summary = goose_iceberg_spec::Summary::new();
        if let Some(rows) = total_records {
            active_snapshot_summary.insert("total-records".to_string(), rows.to_string());
        }
        active_snapshot_summary.insert("total-files-size".to_string(), total_bytes.to_string());
        let has_deletes = !pos_deletes.is_empty() || !eq_deletes.is_empty();
        active_snapshot_summary.insert(
            "total-delete-files".to_string(),
            (pos_deletes.len() + eq_deletes.len()).to_string(),
        );

        let mut manifest_list = Vec::new();
        let mut data_manifest_indices = Vec::new();
        let mut delete_manifest_indices = Vec::new();
        let mut manifest_cache: HashMap<usize, Arc<ParsedManifest>> = HashMap::new();
        if !data.is_empty() {
            let idx = manifest_list.len();
            manifest_list.push(ManifestListEntry {
                manifest_path: "<stage-data>".to_string(),
                manifest_length: 0,
                partition_spec_id: scan.default_spec_id,
                content: 0,
                sequence_number: 0,
                min_sequence_number: 0,
                added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                added_files_count: Some(data.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: total_records,
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                partitions: None,
                first_row_id: None,
            });
            data_manifest_indices.push(idx);
            manifest_cache.insert(
                idx,
                Arc::new(ParsedManifest {
                    data,
                    pos_deletes: Vec::new(),
                    eq_deletes: Vec::new(),
                }),
            );
            if has_deletes {
                let del_idx = manifest_list.len();
                manifest_list.push(ManifestListEntry {
                    manifest_path: "<stage-deletes>".to_string(),
                    manifest_length: 0,
                    partition_spec_id: scan.default_spec_id,
                    content: 1,
                    sequence_number: 0,
                    min_sequence_number: 0,
                    added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                    added_files_count: Some((pos_deletes.len() + eq_deletes.len()) as i32),
                    existing_files_count: Some(0),
                    deleted_files_count: Some(0),
                    added_rows_count: Some(0),
                    existing_rows_count: Some(0),
                    deleted_rows_count: Some(0),
                    partitions: None,
                    first_row_id: None,
                });
                delete_manifest_indices.push(del_idx);
                manifest_cache.insert(
                    del_idx,
                    Arc::new(ParsedManifest {
                        data: Vec::new(),
                        pos_deletes,
                        eq_deletes,
                    }),
                );
            }
        }

        Ok(Self {
            host,
            io,
            metadata_location: None,
            statistics: None,
            properties: HashMap::new(),
            storage_credentials: credentials,
            store,
            object_store_opts: ObjectStoreScanOptions::default(),
            name: name.to_owned(),
            table_dir: PathBuf::from(scan.table_dir),
            table_location: scan.table_location,
            table_uuid: None,
            format_version: scan.format_version,
            current_schema_id: scan.all_schemas.last().map_or(0, |s| s.schema_id),
            current_snapshot_id: scan.current_snapshot_id,
            active_snapshot_id: scan.current_snapshot_id,
            snapshots: Vec::new(),
            active_snapshot_summary,
            next_row_id: scan.next_row_id,
            schema,
            ice_fields: scan.ice_fields,
            all_schemas: scan.all_schemas,
            id_to_col_idx,
            name_mapping,
            default_spec_id: scan.default_spec_id,
            partition_specs,
            manifest_list,
            data_manifest_indices,
            delete_manifest_indices,
            allowed_keys: None,
            manifest_cache: RwLock::new(manifest_cache),
            delete_cache: RwLock::new(LazyDeleteCache::default()),
            footer_cache: RwLock::new(ParquetFooterCache::default()),
            goose_cache: RwLock::new(GooseFileCache::default()),
            resolved_dirs: ResolvedDirs::default(),
            all_data_files: RwLock::new(None),
            manifests_loaded: AtomicUsize::new(0),
            delete_files_loaded: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            pre_pruned: ScanPlanStats {
                total_files: scan.pre_pruned_files,
                pruned_files: scan.pre_pruned_files,
                file_counts_incomplete: scan.file_counts_incomplete,
                ..Default::default()
            },
        })
    }

    pub(crate) fn encode_stage_source_impl(
        &self,
        filters: &[Expr],
    ) -> exn::Result<Option<Vec<u8>>, IoError> {
        self.prefetch_staged_manifests_and_footers(
            filters,
            false,
            true,
            false,
            None,
            &self.object_store_opts,
        )?;
        let (surviving_manifests, mut stats) = self.prune_data_manifests(filters, false, None)?;
        let PrunedManifestScan {
            surviving: surviving_data,
            legacy_pos_deletes,
            legacy_eq_deletes,
        } = self.collect_surviving_data_entries(&surviving_manifests, filters, None, &mut stats)?;

        let mut applicable_pos_deletes: Vec<WireTrackedFile> = Vec::new();
        let mut applicable_eq_deletes: Vec<WireTrackedFile> = Vec::new();

        if !surviving_data.is_empty() {
            let (candidate_pos, candidate_eq) =
                self.collect_candidate_deletes(&legacy_pos_deletes, &legacy_eq_deletes, filters)?;

            let surviving_refs: Vec<(String, &TrackedFile)> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.clone(), entry.tracked))
                .collect();
            let data_index = deletes::SurvivingDataIndex::new(&surviving_refs);
            let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.as_str(), entry.tracked))
                .collect();

            for delete in &candidate_pos {
                let applies = if let Some(target) = delete.file.referenced_data_file.as_deref() {
                    let target_key = self.data_file_key(target);
                    live_by_key
                        .get(target_key.as_str())
                        .is_some_and(|data| pos_delete_applies(delete, data))
                } else {
                    data_index.any_pos_delete_applies(delete, None)
                };
                if applies {
                    self.resolve_checked_location(&delete.file.file_path)?;
                    applicable_pos_deletes.push(WireTrackedFile::from(delete));
                }
            }

            for delete in &candidate_eq {
                if data_index.any_eq_delete_applies(delete, &self.partition_specs) {
                    self.resolve_checked_location(&delete.file.file_path)?;
                    applicable_eq_deletes.push(WireTrackedFile::from(delete));
                }
            }
        }

        let name_mapping = self.name_mapping.as_ref().map(|map| {
            let mut entries: Vec<(String, i32)> =
                map.iter().map(|(k, &v)| (k.clone(), v)).collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries
        });

        let mut partition_specs: Vec<(i32, PartitionSpec)> = self
            .partition_specs
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        partition_specs.sort_by_key(|(k, _)| *k);

        let mut wire_data = Vec::with_capacity(surviving_data.len());
        for entry in &surviving_data {
            self.resolve_checked_location(&entry.tracked.file.file_path)?;
            wire_data.push(IcebergStageDataEntry {
                tracked: WireTrackedFile::from(entry.tracked),
                first_row_id: entry.lineage.0,
                sequence_number: entry.lineage.1,
            });
        }

        let scan = IcebergStageScan {
            table_dir: self.table_dir.to_string_lossy().into_owned(),
            table_location: self.table_location.clone(),
            format_version: self.format_version,
            current_snapshot_id: self.current_snapshot_id,
            next_row_id: self.next_row_id,
            ice_fields: self.ice_fields.clone(),
            all_schemas: self.all_schemas.clone(),
            name_mapping,
            default_spec_id: self.default_spec_id,
            partition_specs,
            surviving_data: wire_data,
            applicable_pos_deletes,
            applicable_eq_deletes,
            pre_pruned_files: stats.pruned_files,
            file_counts_incomplete: stats.file_counts_incomplete,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Iceberg(scan),
            &[],
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }
}
