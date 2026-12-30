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

//! Distributed stage-scan serialization and deserialization for [`TextTableSource`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::Schema;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::glob_hive::HivePartitionSpec;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::open_store_for_location_for_host;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::TextStageFile;
use crate::stage_scan::TextStageScan;
use crate::stage_scan::WireField;
use crate::stage_scan::WireScalar;
use crate::stage_scan::WireSchema;
use crate::stage_scan::WireTextFormat;
use crate::stage_scan::encode_io_stage_scan;
use crate::table_source::TableSource;
use crate::text_source::CsvStripes;
use crate::text_source::TextFileEntry;
use crate::text_source::TextFormat;
use crate::text_source::TextTableSource;

impl TextTableSource {
    pub(crate) fn from_stage_scan(
        name: &str,
        scan: TextStageScan,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_stage_scan_for_host(crate::text_source::ambient_host(), name, scan, credentials)
    }

    pub(crate) fn from_stage_scan_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        scan: TextStageScan,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let format = TextFormat::from(scan.format);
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
            .find(|f| is_remote_uri(&f.key))
            .map(|f| f.key.as_str());
        let io = crate::IoGlobalContext::of(&host);
        let store = if let Some(remote) = first_remote {
            Some(open_store_for_location_for_host(
                Arc::clone(&host),
                remote,
                credentials.clone(),
            )?)
        } else {
            None
        };

        let mut keys = Vec::with_capacity(scan.files.len());
        let mut files = Vec::with_capacity(scan.files.len());
        let mut per_file_values = Vec::with_capacity(scan.files.len());
        let mut physical_hive_values = Vec::with_capacity(scan.files.len());
        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let physical_values = f
                .physical_hive_values
                .into_iter()
                .map(|(idx, value)| {
                    if idx >= physical_schema.len() {
                        exn::bail!(IoError::data_corruption(
                            "Invalid partition column index in scan descriptor"
                        ));
                    }
                    Ok((idx, value.into_ir()?))
                })
                .collect::<exn::Result<HashMap<_, _>, IoError>>()?;
            physical_hive_values.push(Arc::new(physical_values));
            let len_cell = OnceLock::new();
            if let Some(len) = f.file_len {
                let _ = len_cell.set(len);
            }
            let compression = OnceLock::new();
            if let Some(codec) = f.compression {
                let _ = compression.set(codec);
            }
            keys.push(f.key.clone());
            files.push(TextFileEntry {
                key: f.key,
                json_document: f.json_document.map(OnceLock::from).unwrap_or_default(),
                file_len: len_cell,
                compression,
                csv_stripes: parking_lot::Mutex::new(f.csv_stripes.map(|ranges| {
                    let start_lines = f
                        .csv_stripe_start_lines
                        .filter(|lines| lines.len() == ranges.len());
                    CsvStripes {
                        target: scan.stripe_bytes,
                        ranges,
                        start_lines,
                    }
                })),
                csv_positions: OnceLock::new(),
            });
        }

        let hive = HivePartitionSpec {
            fields: hive_fields,
            per_file_values,
        };
        Ok(Self {
            host,
            io,
            name: name.to_owned(),
            options: Arc::new(scan.options),
            format,
            keys,
            stdin: None,
            files,
            physical_schema,
            schema,
            visible_schema,
            hive,
            partition_columns: PartitionLayoutSpec::default(),
            partition_layout: OnceLock::new(),
            physical_hive_values,
            stripe_bytes: scan.stripe_bytes.max(1),
            store,
            storage_credentials: credentials,
            dataset_roots: None,
            revision: None,
            pre_pruned_files: scan.pre_pruned_files,
        })
    }

    pub(crate) fn encode_stage_scan(
        &self,
        filters: &[Expr],
    ) -> exn::Result<Option<Vec<u8>>, IoError> {
        if !self.supports_distributed_scan() {
            return Ok(None);
        }
        let mut stage_files = Vec::with_capacity(self.files.len());
        let mut pre_pruned_files = self.pre_pruned_files;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self.can_prune_file(file_idx, filters) {
                pre_pruned_files += 1;
                continue;
            }
            let hive_values = self
                .hive
                .per_file_values
                .get(file_idx)
                .map(|vals| vals.iter().map(WireScalar::from).collect())
                .unwrap_or_default();
            let (csv_stripes, csv_stripe_start_lines) = {
                let guard = entry.csv_stripes.lock();
                match guard.as_ref().filter(|l| l.target == self.stripe_bytes) {
                    Some(layout) => (Some(layout.ranges.clone()), layout.start_lines.clone()),
                    None => (None, None),
                }
            };
            stage_files.push(TextStageFile {
                key: entry.key.clone(),
                json_document: entry.json_document.get().copied(),
                file_len: entry.file_len.get().copied(),
                compression: entry.compression.get().copied(),
                csv_stripes,
                csv_stripe_start_lines,
                hive_values,
                physical_hive_values: self
                    .physical_hive_values
                    .get(file_idx)
                    .into_iter()
                    .flat_map(|values| values.iter())
                    .map(|(&idx, value)| (idx, WireScalar::from(value)))
                    .collect::<std::collections::BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            });
        }
        let scan = TextStageScan {
            hidden_virtual_cols: self.schema.len() - self.schema().len(),
            format: WireTextFormat::from(self.format),
            options: (*self.options).clone(),
            physical_schema: WireSchema::from(&self.physical_schema),
            hive_fields: self.hive.fields.iter().map(WireField::from).collect(),
            stripe_bytes: self.stripe_bytes,
            files: stage_files,
            pre_pruned_files,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Text(scan),
            &[],
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }
}
