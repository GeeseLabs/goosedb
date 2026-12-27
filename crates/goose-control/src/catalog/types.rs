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

//! Catalog metadata records, registration descriptors, and maintenance DTOs.

use std::collections::HashMap;

pub use goose_dataframe::internal::format_ir_data_type as format_data_type;
use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::Schema;
use serde::Deserialize;
use serde::Serialize;

use crate::catalog_refresh::FileStamp;

pub const SMALL_FILE_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    Parquet,
    Iceberg,
    IcebergRest,
    Csv,
    Tsv,
    Jsonl,
    Memory,
    Goose,
    Custom,
    Sample,
    Temp,
    View,
}

impl TableKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TableKind::Parquet => "parquet",
            TableKind::Iceberg => "iceberg",
            TableKind::IcebergRest => "iceberg_rest",
            TableKind::Csv => "csv",
            TableKind::Tsv => "tsv",
            TableKind::Jsonl => "jsonl",
            TableKind::Memory => "memory",
            TableKind::Goose => "goose",
            TableKind::Custom => "custom",
            TableKind::Sample => "sample",
            TableKind::Temp => "temp",
            TableKind::View => "view",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDto {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

/// Canonical SQL type name used across all HTTP v1 responses (`/api/v1/query`,
/// `/api/v1/tables/{name}`, and `JobRecord.schema`).
pub fn sql_type(name: &str) -> &str {
    match name {
        "INT8" => "TINYINT",
        "INT16" => "SMALLINT",
        "INT32" => "INTEGER",
        "INT64" => "BIGINT",
        "FLOAT32" => "REAL",
        "FLOAT64" => "DOUBLE",
        "UTF8" => "VARCHAR",
        other => other,
    }
}

pub fn schema_to_field_dtos(schema: &Schema) -> Vec<FieldDto> {
    schema
        .fields()
        .iter()
        .map(|f| {
            let formatted = format_data_type(&f.data_type);
            let canonical = sql_type(&formatted);
            FieldDto {
                name: f.name.clone(),
                data_type: if canonical == formatted {
                    formatted
                } else {
                    canonical.to_owned()
                },
                nullable: f.nullable,
            }
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
pub(crate) enum Registration {
    #[default]
    Other,
    Parquet {
        roots: Vec<String>,
        files: Option<Vec<FileStamp>>,
        credentials: StorageCredentials,
    },
    Iceberg {
        pinned: Option<i64>,
        metadata: Option<FileStamp>,
        credentials: StorageCredentials,
    },
    Goose {
        credentials: StorageCredentials,
    },
    Text {
        credentials: StorageCredentials,
    },
    Custom {
        credentials: StorageCredentials,
    },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TableRecord {
    #[serde(skip)]
    pub(crate) registration: Registration,
    // Workspace readers need their grants even when catalog refresh is disabled.
    #[serde(skip)]
    pub(super) external_credentials: Option<StorageCredentials>,
    #[serde(skip)]
    pub(crate) sink_options: goose_ir::SinkOptions,
    #[serde(skip)]
    pub(super) revision: String,
    pub name: String,
    pub kind: TableKind,
    #[serde(serialize_with = "serialize_uri")]
    pub location: String,
    #[serde(default, serialize_with = "serialize_uris")]
    pub paths: Vec<String>,
    #[serde(default)]
    pub partition_by: Vec<String>,
    pub namespace: Option<String>,
    pub snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<i32>,
    pub estimated_rows: Option<u64>,
    pub estimated_bytes: Option<u64>,
    pub schema_fields: Vec<FieldDto>,
}

pub(crate) fn public_location(location: &str) -> String {
    if goose_io::is_remote_uri(location) {
        goose_io::redact_uri(location)
    } else {
        location.to_owned()
    }
}

fn serialize_uri<S: serde::Serializer>(location: &str, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&public_location(location))
}

fn serialize_uris<S: serde::Serializer>(
    locations: &[String],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    locations
        .iter()
        .map(|location| public_location(location))
        .collect::<Vec<_>>()
        .serialize(serializer)
}

impl std::fmt::Debug for TableRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableRecord")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("location", &public_location(&self.location))
            .field(
                "paths",
                &self
                    .paths
                    .iter()
                    .map(|path| public_location(path))
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

impl TableRecord {
    pub(crate) fn new(
        name: String,
        kind: TableKind,
        location: String,
        paths: Vec<String>,
        registration: Registration,
        schema: &Schema,
    ) -> Self {
        Self {
            revision: goose_io::new_run_id(),
            registration,
            external_credentials: None,
            sink_options: Default::default(),
            name,
            kind,
            location,
            paths,
            partition_by: Vec::new(),
            namespace: None,
            snapshot_id: None,
            format_version: None,
            estimated_rows: None,
            estimated_bytes: None,
            schema_fields: schema_to_field_dtos(schema),
        }
    }

    pub(crate) fn with_stats(mut self, rows: Option<u64>, bytes: Option<u64>) -> Self {
        self.estimated_rows = rows;
        self.estimated_bytes = bytes;
        self
    }

    pub(crate) fn with_source_stats(mut self, src: &dyn TableSource) -> Self {
        self.estimated_rows = src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value);
        self.estimated_bytes = src.estimated_size_bytes();
        self
    }

    pub(crate) fn with_partitions(mut self, partition_by: Vec<String>) -> Self {
        self.partition_by = partition_by;
        self
    }

    pub(crate) fn with_snapshot(
        mut self,
        snapshot_id: Option<i64>,
        format_version: Option<i32>,
    ) -> Self {
        self.snapshot_id = snapshot_id;
        self.format_version = format_version;
        self
    }

    pub(crate) fn from_mounted_table(
        name: String,
        namespace: String,
        mount: &goose_io::mounts::MountSpec,
        resolved: goose_dataframe::context::MountedTable,
    ) -> Self {
        use goose_io::mounts::MountKind;

        let goose_dataframe::context::MountedTable {
            source,
            location,
            credentials,
        } = resolved;
        let mut record = Self::from_source(name, location, &*source, credentials);
        record.namespace = Some(namespace);
        if mount.kind == MountKind::IcebergRest {
            record.kind = TableKind::IcebergRest;
        }
        record
    }

    pub(super) fn from_source(
        name: String,
        location: String,
        source: &dyn TableSource,
        credentials: StorageCredentials,
    ) -> Self {
        let any = source.as_any();
        let default_paths = || {
            if location.is_empty() || location.starts_with("memory://") {
                Vec::new()
            } else {
                vec![location.clone()]
            }
        };
        let mut snapshot_id = None;
        let mut format_version = None;
        let (kind, partition_by, registration, paths) =
            if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
                snapshot_id = iceberg.current_snapshot_id();
                format_version = Some(iceberg.format_version());
                (
                    TableKind::Iceberg,
                    iceberg.partition_columns(),
                    Registration::Iceberg {
                        pinned: None,
                        metadata: None,
                        credentials,
                    },
                    default_paths(),
                )
            } else if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
                (
                    TableKind::Parquet,
                    pq.partition_columns(),
                    Registration::Parquet {
                        roots: vec![location.clone()],
                        files: None,
                        credentials,
                    },
                    pq.keys().to_vec(),
                )
            } else if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
                let kind = match text.format() {
                    goose_io::TextFormat::Csv => TableKind::Csv,
                    goose_io::TextFormat::Tsv => TableKind::Tsv,
                    goose_io::TextFormat::Jsonl => TableKind::Jsonl,
                };
                (
                    kind,
                    text.partition_columns(),
                    Registration::Text { credentials },
                    text.keys().to_vec(),
                )
            } else if any.is::<goose_io::GooseTableSource>() {
                (
                    TableKind::Goose,
                    Vec::new(),
                    Registration::Goose { credentials },
                    default_paths(),
                )
            } else if any.is::<goose_sample::SampleTableSource>()
                || any.is::<goose_sample::SampleMetadataSource>()
            {
                (
                    TableKind::Sample,
                    Vec::new(),
                    Registration::Other,
                    Vec::new(),
                )
            } else if !location.is_empty() && !location.starts_with("memory://") {
                (
                    TableKind::Custom,
                    Vec::new(),
                    Registration::Custom { credentials },
                    vec![location.clone()],
                )
            } else {
                (
                    TableKind::Memory,
                    Vec::new(),
                    Registration::Other,
                    Vec::new(),
                )
            };
        let mut record = Self::new(name, kind, location, paths, registration, source.schema())
            .with_partitions(partition_by)
            .with_snapshot(snapshot_id, format_version)
            .with_source_stats(source);
        record.revision.clear();
        record
    }

    pub(crate) fn fingerprint_revision(&self) -> String {
        self.revision.clone()
    }

    #[cfg(feature = "test-utils")]
    pub fn registration_fingerprint_for_test(&self) -> String {
        match &self.registration {
            Registration::Parquet { files, .. } => format!("parquet:{files:?}"),
            Registration::Iceberg { metadata, .. } => {
                format!("iceberg:{:?}:{metadata:?}", self.snapshot_id)
            }
            _ => format!("{}:{}:{:?}", self.kind.as_str(), self.revision, self.paths),
        }
    }

    pub fn pinned_snapshot_id(&self) -> Option<i64> {
        match &self.registration {
            Registration::Iceberg { pinned, .. } => *pinned,
            _ => None,
        }
    }

    pub(crate) fn storage_credentials(&self) -> StorageCredentials {
        match &self.registration {
            Registration::Parquet { credentials, .. }
            | Registration::Iceberg { credentials, .. }
            | Registration::Text { credentials, .. }
            | Registration::Custom { credentials }
            | Registration::Goose { credentials } => credentials.clone(),
            Registration::Other => self.external_credentials.clone().unwrap_or_default(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct IcebergSnapshotDto {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    #[serde(serialize_with = "serialize_uri")]
    pub manifest_list: String,
    pub summary: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_row_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_rows: Option<i64>,
}

impl std::fmt::Debug for IcebergSnapshotDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSnapshotDto")
            .field("snapshot_id", &self.snapshot_id)
            .field("manifest_list", &public_location(&self.manifest_list))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct FileDiagnosticDto {
    #[serde(serialize_with = "serialize_uri")]
    pub path: String,
    pub size_bytes: u64,
    pub num_rows: u64,
    pub num_row_groups: usize,
    pub is_small_file: bool,
}

impl std::fmt::Debug for FileDiagnosticDto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileDiagnosticDto")
            .field("path", &public_location(&self.path))
            .field("size_bytes", &self.size_bytes)
            .field("num_rows", &self.num_rows)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TableMaintenanceReport {
    pub table_name: String,
    pub format: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<i32>,
    #[serde(serialize_with = "serialize_uri")]
    pub location: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub total_rows: u64,
    pub total_row_groups: usize,
    pub avg_file_size_bytes: u64,
    pub avg_row_group_rows: u64,
    pub small_file_count: usize,
    pub small_file_threshold_bytes: u64,
    pub delete_file_count: usize,
    pub compaction_recommended: bool,
    pub compaction_reason: String,
    pub current_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_row_id: Option<i64>,
    pub snapshots: Vec<IcebergSnapshotDto>,
    pub files: Vec<FileDiagnosticDto>,
}

impl std::fmt::Debug for TableMaintenanceReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableMaintenanceReport")
            .field("table_name", &self.table_name)
            .field("location", &public_location(&self.location))
            .field("file_count", &self.file_count)
            .field("files", &self.files)
            .field("snapshots", &self.snapshots)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl TableRecord {
    pub fn is_other_registration_for_test(&self) -> bool {
        matches!(self.registration, Registration::Other)
    }
}
