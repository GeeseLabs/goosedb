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

//! Apache Iceberg table writes.
//!
//! [`IcebergTableWriter`] commits staged Parquet or `.goose` data files to local (`commit`) or
//! remote (`remote`) tables, creates empty tables (`create`), and writes complete tables from
//! in-memory batches (`batch`). A commit prepares the next table state from the current
//! metadata (`prepare`), resolves field IDs and evolves the schema and partition spec
//! (`schema`), builds the snapshot's manifests (`snapshot`) from Parquet footer or `.goose`
//! catalog statistics (`stats`), and publishes the new metadata file (`publish`). The table
//! property `write.format.default` selects the format of newly written data files; each
//! manifest entry records the format of its own file, so one snapshot may mix both.

mod alter;
mod batch;
mod commit;
mod create;
pub(crate) mod prepare;
pub(crate) mod publish;
mod remote;
pub(crate) mod schema;
pub(crate) mod snapshot;
pub(crate) use snapshot::validate_staged_partition_map;
pub(crate) use snapshot::validate_staged_partition_map_with_lookup;
pub(crate) mod stats;
mod truncate;

use std::collections::HashMap;
use std::path::PathBuf;

pub use goose_ir::PartitionConfig;
pub use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;

pub use self::alter::alter_table;
pub use self::batch::BatchTableWriteOptions;
pub(crate) use self::prepare::new_table_uuid;
pub(crate) use self::prepare::preflight_existing_overwrite;
pub(crate) use self::prepare::preflight_expected_snapshot_id;
pub(crate) use self::prepare::preflight_idempotent_replay;
pub(crate) use self::publish::CommitArtifacts;
pub(crate) use self::publish::current_timestamp_ms;
pub(crate) use self::publish::load_existing_metadata_version;
pub(crate) use self::publish::move_file;
pub(crate) use self::publish::serialize_iceberg_metadata_json;
pub(crate) use self::publish::write_metadata_and_hint;
pub(crate) use self::publish::write_remote_metadata_and_hint;
pub(crate) use self::publish::write_remote_metadata_and_hint_in;
pub use self::schema::ir_schema_to_iceberg_spec_schema;
pub use self::schema::resolve_existing_iceberg_write_format;
pub(crate) use self::schema::resolve_iceberg_write_layout_location;
pub(crate) use self::snapshot::compute_partition_summaries;
pub use self::stats::ParquetFooterStats;
pub(crate) use self::stats::compute_data_file_stats;
pub(crate) use self::stats::compute_parquet_footer_stats_from_metadata;
pub(crate) use self::stats::goose_file_stats;
pub(crate) use self::stats::validate_precomputed_footer_stats;
use crate::IoError;
use crate::iceberg::metadata::IcebergTableMetadata;

/// Recheck an unpublished candidate against the metadata loaded for this attempt.
pub(crate) fn allocate_snapshot_id(
    metadata: Option<&IcebergTableMetadata>,
    retry_id: Option<i64>,
) -> exn::Result<i64, IoError> {
    allocate_snapshot_id_with(metadata, retry_id, || {
        let mut bytes = [0; 8];
        aws_lc_rs::rand::fill(&mut bytes)
            .map_err(|_| IoError::internal("Failed to generate Iceberg snapshot ID"))?;
        Ok(i64::from_le_bytes(bytes) & i64::MAX)
    })
}

const MAX_SNAPSHOT_ID_DRAWS: usize = 64;

pub(crate) fn allocate_snapshot_id_with(
    metadata: Option<&IcebergTableMetadata>,
    mut retry_id: Option<i64>,
    mut draw: impl FnMut() -> exn::Result<i64, IoError>,
) -> exn::Result<i64, IoError> {
    for _ in 0..MAX_SNAPSHOT_ID_DRAWS {
        let id = retry_id.take().map_or_else(&mut draw, Ok)?;
        if id <= 0 {
            continue;
        }
        let Some(meta) = metadata else {
            return Ok(id);
        };
        let in_log = meta
            .extra
            .get("snapshot-log")
            .and_then(|v| v.as_array())
            .is_some_and(|log| {
                log.iter()
                    .any(|entry| entry["snapshot-id"].as_i64() == Some(id))
            });
        let in_history = meta
            .snapshots
            .iter()
            .any(|s| s.snapshot_id == id || s.parent_snapshot_id == Some(id));
        if !in_log && !in_history && meta.current_snapshot_id != Some(id) {
            return Ok(id);
        }
    }
    Err(IoError::internal(format!(
        "Failed to allocate a unique positive Iceberg snapshot ID after {MAX_SNAPSHOT_ID_DRAWS} attempts"
    ))
    .into())
}

/// Default Apache Iceberg table format version produced by Goose sinks.
pub const DEFAULT_ICEBERG_FORMAT_VERSION: u8 = 3;

/// Reserved Apache Iceberg field IDs for v2 positional delete Parquet files.
pub use goose_iceberg_spec::PATH_ID as POS_DELETE_FILE_PATH_FIELD_ID;
pub use goose_iceberg_spec::POS_ID as POS_DELETE_POS_FIELD_ID;

/// Pre-written data file staged for atomic commit into an Apache Iceberg snapshot. A
/// `relative_name` ending in `.goose` marks a `.goose` data file; any other name is Parquet.
#[derive(Debug, Clone)]
pub struct IcebergStagedFile {
    pub staged_path: PathBuf,
    pub relative_name: String,
    pub partition_values: HashMap<String, Option<ScalarValue>>,
    pub rows_written: u64,
    pub bytes_written: u64,
    /// Set when a remote worker has already uploaded this file directly to object storage.
    pub remote_uri: Option<String>,
    /// Precomputed Parquet footer stats calculated on the worker before removing its local temp
    /// file, avoiding any Coordinator read from local `/tmp`.
    pub precomputed_stats: Option<ParquetFooterStats>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergCommitMode {
    Overwrite,
    Append,
}

#[derive(Debug, Clone)]
pub struct IcebergCommitResult {
    pub format_version: u8,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub metadata_version: u64,
    pub first_row_id: Option<i64>,
    pub next_row_id: Option<i64>,
    pub committed_files: Vec<PathBuf>,
}

/// Writes a local Apache Iceberg v2 or v3 table directory with data files,
/// Avro manifests, manifest list, TableMetadata JSON, `version-hint.text`,
/// and optional positional delete files (v2 Parquet) or Deletion Vectors (v3 Puffin/Roaring64).
pub struct IcebergTableWriter;
