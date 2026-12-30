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

//! Stage-scan footer deserialization and Hive partition consistency checks for
//! [`ParquetTableSource`].

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

use crate::IoError;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::parse_hive_value_for_type;
use crate::object_store::ObjectStore;
use crate::parquet_reader::CachedParquetFile;
use crate::parquet_reader::ColumnEstimates;
use crate::parquet_reader::LazyParquetFile;
use crate::parquet_reader::ParquetFiles;
use crate::parquet_reader::ParquetListing;
use crate::parquet_reader::ParquetTableSource;
use crate::parquet_reader::local_snapshot;
use crate::parquet_reader::metadata;
use crate::parquet_reader::metadata::build_cached_parquet_file;
use crate::parquet_reader::metadata::row_group_rows;
use crate::parquet_reader::morsel;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::pread::ColumnChunkSlice;
use crate::stage_scan::ParquetStageScan;

impl ParquetTableSource {
    pub(crate) fn from_stage_scan(
        name: &str,
        scan: ParquetStageScan,
        footer_blobs: &[bytes::Bytes],
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<Self>, IoError> {
        Self::from_stage_scan_for_host(
            crate::parquet_reader::ambient_host(),
            name,
            scan,
            footer_blobs,
            credentials,
        )
    }

    pub(crate) fn from_stage_scan_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        scan: ParquetStageScan,
        footer_blobs: &[bytes::Bytes],
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<Self>, IoError> {
        let physical_schema = scan.physical_schema.into_ir()?;
        let mut hive_fields = Vec::with_capacity(scan.hive_fields.len());
        for f in scan.hive_fields {
            hive_fields.push(f.into_ir()?);
        }
        let mut full_fields = physical_schema.fields.to_vec();
        full_fields.extend(hive_fields.iter().cloned());
        let schema = Schema::new(full_fields);
        let visible_schema = crate::stage_scan::without_hidden_virtual(
            &schema,
            hive_fields.len(),
            scan.hidden_virtual_cols,
        )?;

        let first_remote = scan
            .files
            .iter()
            .find(|f| crate::is_remote_uri(&f.key))
            .map(|f| f.key.as_str());
        let io = crate::IoGlobalContext::of(&host);
        let object_store: Option<Arc<dyn ObjectStore>> = if let Some(remote) = first_remote {
            Some(crate::opendal_store::open_store_for_location_for_host(
                Arc::clone(&host),
                remote,
                credentials.clone(),
            )?)
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        let mut paths = Vec::with_capacity(scan.files.len());
        let mut keys = Vec::with_capacity(scan.files.len());
        let mut per_file_values = Vec::with_capacity(scan.files.len());
        let mut lazy_files = Vec::with_capacity(scan.files.len());
        let mut total_rows = 0u64;
        let mut row_source = Provenance::ParquetFooter;
        let mut total_bytes = 0u64;

        let local_snapshot = object_store.is_none()
            && hive_fields.len() == scan.hidden_virtual_cols
            && scan.pre_pruned_files == 0
            && (1..=local_snapshot::MAX_FILES).contains(&scan.files.len())
            && scan
                .files
                .iter()
                .all(|file| file.file_rows.is_some() && !file.key.contains('='));

        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let path = PathBuf::from(&f.key);
            let cell = OnceLock::new();
            let mut decoded_from_blob = false;
            if object_store.is_some()
                && let (Some(sz), Some(bidx)) = (f.file_size, f.footer_blob_idx)
                && let Some(blob) = footer_blobs.get(bidx)
                && (blob.len() as u64) <= sz
            {
                let footer_start = sz - blob.len() as u64;
                let slice = ColumnChunkSlice::from_bytes(blob.clone(), footer_start, sz);
                let reader = SerializedFileReader::new(slice).map_err(|e| {
                    IoError::data_corruption(format!(
                        "Failed to decode stage Parquet footer for '{}': {e}",
                        f.key
                    ))
                })?;
                let meta = Arc::new(reader.metadata().clone());
                let cf = build_cached_parquet_file(
                    metadata::ParquetFileInput {
                        path: path.clone(),
                        key: f.key.clone(),
                        pread: None,
                        metadata: meta,
                        footer_and_tail: Some((blob.clone(), blob.clone())),
                        file_size: sz,
                    },
                    Some(&physical_schema),
                )?;
                total_rows += cf.total_rows;
                total_bytes += sz;
                decoded_from_blob = true;
                let _ = cell.set(cf);
            }
            if !decoded_from_blob {
                if f.file_rows.is_none() {
                    row_source = Provenance::StageFallback;
                } else if row_source == Provenance::ParquetFooter {
                    row_source = Provenance::StageMetadata;
                }
                total_rows =
                    total_rows.saturating_add(f.file_rows.unwrap_or(scan.fallback_rows_per_file));
                total_bytes =
                    total_bytes.saturating_add(f.file_size.unwrap_or(scan.fallback_bytes_per_file));
            }
            paths.push(path.clone());
            keys.push(f.key.clone());
            lazy_files.push(LazyParquetFile {
                path,
                key: f.key,
                known_size: f.file_size,
                known_rows: f.file_rows,
                loaded: cell,
            });
        }

        let hive = HivePartitionSpec {
            fields: hive_fields,
            per_file_values,
        };
        // Reuse the worker's version-checked open descriptors for an ordinary
        // local stage. The wire schema and virtual values still bind the scan.
        // Leave unavailable or incompatible inputs to the usual lazy reader.
        if local_snapshot {
            let listing = ParquetListing {
                files: keys
                    .iter()
                    .map(|uri| ExpandedFile {
                        uri: uri.clone(),
                        scan_root: None,
                    })
                    .collect(),
                sizes: HashMap::new(),
                has_glob_or_dir: false,
            };
            if let Ok(Some(source)) = listing
                .open_shared_for_host(Arc::clone(&host), name, credentials.clone(), false)
                .map(|s| {
                    Some(s).filter(|source| {
                        source.physical_schema == physical_schema
                            && source.schema == schema
                            && source.visible_schema == visible_schema
                            && source.keys == keys
                            && source.hive.per_file_values == hive.per_file_values
                    })
                })
            {
                return Ok(source);
            }
        }
        let all_eager = hive.fields.len() == scan.hidden_virtual_cols
            && !lazy_files.is_empty()
            && lazy_files.iter().all(|lf| lf.loaded.get().is_some());
        let files = if all_eager {
            ParquetFiles::Eager(
                lazy_files
                    .into_iter()
                    .map(|lf| lf.loaded.into_inner().expect("verified loaded"))
                    .collect(),
            )
        } else {
            ParquetFiles::Lazy(lazy_files)
        };
        let object_store_opts = ObjectStoreScanOptions::default_for_host(&host);
        Ok(Arc::new(Self {
            host,
            io,
            name: name.to_owned(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema,
            schema,
            visible_schema,
            hive,
            partition_layout: PartitionLayoutSpec::default(),
            physical_hive_values: Vec::new(),
            files,
            total_rows: match row_source {
                Provenance::ParquetFooter => Estimate::Exact {
                    value: total_rows,
                    source: row_source,
                },
                _ => Estimate::Point {
                    value: total_rows,
                    source: row_source,
                },
            },
            total_bytes,
            object_store,
            object_store_opts,
            storage_credentials: credentials,
            hive_partitioning: true,
            revision: None,
            pre_pruned_files: scan.pre_pruned_files,
            file_slots: OnceLock::new(),
        }))
    }
}

pub(crate) fn footer_partition_layout(
    files: &[CachedParquetFile],
    path_keys: &[String],
    encoding: Option<crate::dataset_layout::PartitionColumnEncoding>,
) -> PartitionLayoutSpec {
    let footer_partitions = files
        .iter()
        .map(|f| crate::dataset_layout::decode_footer_partition_columns(&f.metadata))
        .find(|columns| !columns.is_empty())
        .unwrap_or_default();
    PartitionLayoutSpec::merge(&footer_partitions, path_keys, encoding)
}

pub(crate) fn validate_physical_hive_consistency(
    files: &[CachedParquetFile],
    physical_schema: &Schema,
    raw_per_file: &[HashMap<String, Option<String>>],
) -> exn::Result<(), IoError> {
    for (file_idx, cf) in files.iter().enumerate() {
        let Some(raw_map) = raw_per_file.get(file_idx) else {
            continue;
        };
        if raw_map.is_empty() {
            continue;
        }
        for (phys_idx, field) in physical_schema.fields().iter().enumerate() {
            let Some(raw_opt) = raw_map.get(&field.name.to_ascii_lowercase()) else {
                continue;
            };
            let expected = parse_hive_value_for_type(raw_opt.as_deref(), &field.data_type);
            if raw_opt.is_some() && expected.is_null() {
                exn::bail!(IoError::data_corruption(format!(
                    "Partition value conflict in '{}': path value {:?} is incompatible with column '{}' type {}",
                    crate::redact_uri(&cf.key),
                    raw_opt,
                    field.name,
                    field.data_type.sql_name()
                )));
            }
            let Some(file_col) = cf.col_map[phys_idx] else {
                continue;
            };
            if cf.total_rows == 0 {
                continue;
            }
            for rg_idx in 0..cf.metadata.num_row_groups() {
                let rg_rows = row_group_rows(cf.metadata.row_group(rg_idx))? as u64;
                if rg_rows == 0 {
                    continue;
                }
                if let Some(stats) = cf.rg_col_stats(rg_idx, phys_idx) {
                    if expected.is_null() {
                        if stats.min.is_some()
                            || stats.max.is_some()
                            || stats.null_count.is_some_and(|n| n < rg_rows)
                        {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects NULL for '{}' but file contains non-null values",
                                crate::redact_uri(&cf.key),
                                field.name
                            )));
                        }
                        if stats.null_count == Some(rg_rows) {
                            continue;
                        }
                    } else {
                        if stats.null_count.is_some_and(|n| n > 0)
                            || stats.min.as_ref().is_some_and(|m| m != &expected)
                            || stats.max.as_ref().is_some_and(|m| m != &expected)
                        {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects '{}' = {} but file contains conflicting values",
                                crate::redact_uri(&cf.key),
                                field.name,
                                expected
                            )));
                        }
                        if stats.null_count == Some(0)
                            && stats.min.as_ref() == Some(&expected)
                            && stats.max.as_ref() == Some(&expected)
                        {
                            continue;
                        }
                    }
                }
                // Fallback when row-group min/max/null_count stats are absent or incomplete:
                // decode the partition column for this local row group to enforce fail-closed
                // consistency even when the query projects away the partition column.
                if let Some(pread) = &cf.pread
                    && cf.root_leaf_ranges[file_col].len() == 1
                {
                    let leaf_col = cf.root_leaf_ranges[file_col].start;
                    let reader = SerializedFileReader::new(pread.clone()).map_err(|e| {
                        IoError::data_corruption(format!("Failed to read Parquet file: {e}"))
                    })?;
                    let rg_reader = reader.get_row_group(rg_idx).map_err(|e| {
                        IoError::data_corruption(format!("Failed to read Parquet row group: {e}"))
                    })?;
                    let batch = morsel::decode_rg_column_slice(
                        rg_reader.as_ref(),
                        leaf_col,
                        &cf.file_schema.field(file_col).data_type,
                        0,
                        rg_rows as usize,
                    )?;
                    let col = if batch.data_type() != field.data_type {
                        goose_function::cast_vector(&batch, &field.data_type)
                            .map_err(IoError::from_vector)?
                    } else {
                        batch
                    };
                    for row in 0..col.len() {
                        let actual = col.get_scalar(row);
                        if actual != expected {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects '{}' = {} but row {row} has {}",
                                crate::redact_uri(&cf.key),
                                field.name,
                                expected,
                                actual
                            )));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
pub(crate) fn synthetic_parquet_table_source(cached: CachedParquetFile) -> ParquetTableSource {
    let host = crate::parquet_reader::ambient_host();
    let io = crate::IoGlobalContext::of(&host);
    let object_store_opts = ObjectStoreScanOptions::default_for_host(&host);
    let schema = cached.file_schema.clone();
    let total = cached.total_rows;
    ParquetTableSource {
        host,
        io,
        name: "synthetic".to_string(),
        paths: vec![],
        keys: vec!["synthetic.parquet".to_string()],
        column_estimates: vec![ColumnEstimates::default(); schema.len()],
        physical_schema: schema.clone(),
        schema,
        visible_schema: None,
        hive: HivePartitionSpec::default(),
        partition_layout: PartitionLayoutSpec::default(),
        physical_hive_values: Vec::new(),
        files: ParquetFiles::Eager(vec![cached]),
        total_rows: Estimate::Exact {
            value: total,
            source: Provenance::ParquetFooter,
        },
        total_bytes: 0,
        object_store: None,
        object_store_opts,
        storage_credentials: Default::default(),
        hive_partitioning: true,
        revision: None,
        pre_pruned_files: 0,
        file_slots: Default::default(),
    }
}
