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

mod backend;
mod commit;
mod execute;
mod maintain_guard;
mod maintenance;
mod plan;
mod sort;

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

pub(crate) use backend::CompactBackend;
use backend::LoadedTable;
pub(crate) use backend::ManifestFileNaming;
pub(crate) use backend::ManifestWriteGuard;
pub(crate) use backend::SnapshotManifestWriteCtx;
pub(crate) use backend::SnapshotVersionIds;
pub(crate) use backend::assign_compaction_manifest_row_ids;
use backend::canonical_partition_key;
use backend::partition_lookup_schema;
pub(crate) use backend::partition_specs_map;
use backend::validate_maintenance_version;
use backend::validate_output_spec;
use backend::validate_output_specs;
pub(crate) use backend::write_snapshot_manifests;
pub use commit::cleanup_aborted_remote_compaction;
pub use commit::commit_data_compaction;
pub use commit::commit_data_compaction_catalog;
pub use commit::commit_data_compaction_location;
pub use commit::rewrite_manifests;
pub use commit::rewrite_manifests_catalog;
pub use commit::rewrite_manifests_location;
pub use execute::CompactionExecution;
pub use execute::execute_compaction_group;
pub use execute::execute_compaction_group_location;
pub use execute::execute_managed_compaction_group;
pub(crate) use execute::execute_managed_compaction_group_with_credentials;
use goose_ir::ScalarValue;
use goose_ir::WriteOriginWire;
pub use maintain_guard::RowsetDigest;
pub use maintain_guard::validate_maintain_commit_operation;
pub use maintain_guard::validate_replace_rowset_equivalence;
pub use maintain_guard::validate_snapshot_gc_transition;
pub use maintenance::expire_snapshots;
pub use maintenance::expire_snapshots_catalog;
pub use maintenance::expire_snapshots_location;
pub use maintenance::orphan_cutoff_ms;
pub(crate) use maintenance::purge_files;
pub use maintenance::remove_orphan_files;
pub use maintenance::remove_orphan_files_catalog;
pub use maintenance::remove_orphan_files_location;
pub use plan::plan_data_compaction;
pub use plan::plan_data_compaction_catalog;
pub use plan::plan_data_compaction_location;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::ParquetEncodeReport;
pub(crate) use crate::iceberg::catalog::Attempt;
pub use crate::iceberg::catalog::CatalogTableTarget;
pub(crate) use crate::iceberg::catalog::retry_overtaken;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::reader::TrackedFile;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::validate_sink_run_id;
use crate::sink::validate_staging_dir;

pub const DEFAULT_COMPACT_TARGET_FILE_BYTES: u64 = 128 * 1024 * 1024;
pub(crate) const DEFAULT_COMPACT_MIN_FILE_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_COMPACT_MANIFEST_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionStrategy {
    #[default]
    Auto,
    Binpack,
    Cluster,
    ZOrder,
    Hilbert,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompactionOrder {
    pub strategy: CompactionStrategy,
    pub columns: Vec<String>,
    /// (descending, nulls last) for inherited Iceberg sort fields.
    pub directions: Vec<(bool, bool)>,
}

/// Configuration for Apache Iceberg data compaction (`rewrite_data_files`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DataCompactionConfig {
    pub strategy: CompactionStrategy,
    pub cluster_by: Vec<String>,
    pub batch_groups: usize,
    pub max_batch_bytes: u64,
    pub max_group_bytes: Option<u64>,
    pub max_file_size_bytes: Option<u64>,
    pub target_file_size_bytes: u64,
    pub min_file_size_bytes: u64,
    pub min_input_files: usize,
    pub rewrite_files_with_deletes: bool,
    pub force_rewrite_all: bool,
    pub sort_by: Vec<String>,
    pub encoder: AdaptiveEncoderConfig,
    /// Writer identity checked against the table's ownership when planning and committing.
    #[serde(
        default,
        skip_serializing_if = "WriteOriginWire::is_adhoc",
        with = "crate::iceberg::ownership::WriteOriginDef"
    )]
    pub write_origin: WriteOriginWire,
    /// When true, the commit layer cryptographically verifies order-independent logical rowset
    /// equivalence between replaced input files and compacted outputs before publishing metadata.
    #[serde(default)]
    pub verify_rowset_equivalence: bool,
}

impl Default for DataCompactionConfig {
    fn default() -> Self {
        Self {
            strategy: CompactionStrategy::Auto,
            cluster_by: Vec::new(),
            batch_groups: 64,
            max_batch_bytes: 1 << 30,
            max_group_bytes: None,
            max_file_size_bytes: None,
            target_file_size_bytes: DEFAULT_COMPACT_TARGET_FILE_BYTES,
            min_file_size_bytes: DEFAULT_COMPACT_MIN_FILE_BYTES,
            min_input_files: 2,
            rewrite_files_with_deletes: true,
            force_rewrite_all: false,
            sort_by: Vec::new(),
            encoder: AdaptiveEncoderConfig::default(),
            write_origin: WriteOriginWire::Adhoc,
            verify_rowset_equivalence: false,
        }
    }
}

/// One bin-packed, partition-pure compaction group planned for parallel or distributed execution.
#[derive(Debug, Clone)]
pub struct CompactionGroupPlan {
    pub group_id: usize,
    pub partition_spec_id: i32,
    pub partition_values: HashMap<String, Option<ScalarValue>>,
    pub input_file_paths: Vec<String>,
    pub input_bytes: u64,
    pub input_rows: u64,
    pub has_deletes: bool,
}

/// Full data compaction plan anchored to `base_snapshot_id` for optimistic concurrency control.
#[derive(Debug, Clone)]
pub struct DataCompactionPlan {
    pub order: CompactionOrder,
    pub write_options: goose_ir::SinkOptions,
    pub table_dir: PathBuf,
    /// Unified location URI (remote `s3://`/`gs://`/`az://` or local path).
    pub table_location: Option<String>,
    pub base_metadata_location: Option<String>,
    /// Identity and active schema of the planned table. A commit rebased on a newer snapshot
    /// must find both unchanged.
    pub base_table_uuid: String,
    pub base_schema_id: i32,
    pub base_snapshot_id: i64,
    pub base_metadata_version: u64,
    pub format_version: u8,
    pub total_data_files_before: usize,
    pub total_delete_files_before: usize,
    /// All live data bytes in the base snapshot, including files outside the rewrite groups.
    pub total_data_bytes_before: u64,
    pub groups: Vec<CompactionGroupPlan>,
    pub verify_rowset_equivalence: bool,
}

impl DataCompactionPlan {
    pub fn location(&self) -> String {
        self.table_location
            .clone()
            .unwrap_or_else(|| self.table_dir.to_string_lossy().into_owned())
    }
}

/// Serializable work unit sent to local threads or remote TCP `WorkerNode`s.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionGroupTask {
    pub table_dir: PathBuf,
    #[serde(default)]
    pub table_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_metadata_location: Option<String>,
    #[serde(default, with = "crate::credentials::serde_wire_grants")]
    pub storage_credentials: Vec<goose_vector::WireGrantEntry>,
    pub base_snapshot_id: i64,
    pub group_id: usize,
    pub partition_spec_id: i32,
    pub input_file_paths: Vec<String>,
    pub target_file_size_bytes: u64,
    pub sort_by: Vec<String>,
    pub encoder: AdaptiveEncoderConfig,
    pub staging_dir: PathBuf,
    pub run_id: String,
    pub worker_id: usize,
}

impl CompactionGroupTask {
    pub fn location(&self) -> String {
        self.table_location
            .clone()
            .unwrap_or_else(|| self.table_dir.to_string_lossy().into_owned())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionStagedOutput {
    pub staged_path: PathBuf,
    pub relative_name: String,
    pub rows_written: u64,
    pub bytes_written: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode_report: Option<ParquetEncodeReport>,
    /// Set when a remote worker uploaded this compacted file directly to remote object storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_uri: Option<String>,
    /// Precomputed Parquet footer stats calculated on the worker before deleting its local temp
    /// file, avoiding any Coordinator read from local `/tmp`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub footer_stats: Option<crate::iceberg::writer::ParquetFooterStats>,
}

/// Serializable result returned by a local driver or remote TCP `WorkerNode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionGroupOutcome {
    pub group_id: usize,
    pub worker_id: usize,
    pub staging_dir: PathBuf,
    pub outputs: Vec<CompactionStagedOutput>,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub elapsed_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataCompactionReport {
    pub committed: bool,
    pub base_snapshot_id: Option<i64>,
    pub new_snapshot_id: Option<i64>,
    pub format_version: u8,
    pub groups_compacted: usize,
    #[serde(default)]
    pub conflicted_groups: Vec<usize>,
    pub data_files_before: usize,
    pub data_files_after: usize,
    pub files_rewritten: usize,
    pub files_created: usize,
    pub delete_files_before: usize,
    pub delete_files_after: usize,
    pub delete_files_absorbed: usize,
    /// Live data file sizes in the base and resulting snapshots. Excludes delete files.
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub rows_rewritten: u64,
    pub encode_reports: Vec<ParquetEncodeReport>,
    pub wall_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RewriteManifestsReport {
    pub committed: bool,
    pub new_snapshot_id: Option<i64>,
    pub manifests_before: usize,
    pub manifests_after: usize,
    pub data_files_tracked: usize,
    pub delete_files_tracked: usize,
    pub wall_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExpireSnapshotsReport {
    pub snapshots_before: usize,
    pub snapshots_after: usize,
    pub snapshots_expired: usize,
    pub files_deleted: usize,
    pub bytes_freed: u64,
    pub wall_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrphanFilesReport {
    pub dry_run: bool,
    pub orphan_files_found: usize,
    pub orphan_files_deleted: usize,
    pub bytes_reclaimed: u64,
    pub orphan_paths: Vec<String>,
    pub wall_ms: f64,
}

pub fn encode_compaction_task_json(task: &CompactionGroupTask) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(task).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode CompactionGroupTask: {e}"
        )))
    })
}

/// Extended task envelope. Plain tasks still decode with their original SORT_BY.
#[derive(Debug, Serialize, Deserialize)]
pub struct CompactionRequest {
    #[serde(flatten)]
    pub task: CompactionGroupTask,
    #[serde(default)]
    pub strategy: CompactionStrategy,
    #[serde(default)]
    pub directions: Vec<(bool, bool)>,
}

impl std::ops::Deref for CompactionRequest {
    type Target = CompactionGroupTask;
    fn deref(&self) -> &Self::Target {
        &self.task
    }
}

impl CompactionRequest {
    pub fn encode(&self) -> exn::Result<Vec<u8>, IoError> {
        serde_json::to_vec(self).map_err(|e| IoError::internal(e.to_string()).into())
    }
}

pub fn decode_compaction_task_json(bytes: &[u8]) -> exn::Result<CompactionRequest, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode CompactionGroupTask: {e}"
        )))
    })
}

pub fn encode_compaction_outcome_json(
    outcome: &CompactionGroupOutcome,
) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(outcome).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode CompactionGroupOutcome: {e}"
        )))
    })
}

pub fn decode_compaction_outcome_json(
    bytes: &[u8],
) -> exn::Result<CompactionGroupOutcome, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode CompactionGroupOutcome: {e}"
        )))
    })
}

/// Returns the logical staging path used for remote compaction runs (remote compaction encodes
/// 100% in memory with zero local filesystem touches).
pub fn remote_compaction_staging_dir(run_id: &str) -> PathBuf {
    PathBuf::from("remote-compaction").join(run_id)
}

const COMPACTION_STAGING: &str = ".goose-compaction";
const RUN_LOCK: &str = ".run-lock";

/// Coordinates staging ownership across the coordinator and workers on the shared filesystem.
pub struct CompactionRun {
    table: PathBuf,
    run_id: String,
    staging_dir: PathBuf,
    lock: std::fs::File,
}

impl CompactionRun {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    /// Cleans up abandoned runs, then returns a new guard if the plan has work to do.
    pub fn start(table: &Path, needs_work: bool) -> exn::Result<Option<Self>, IoError> {
        let _table_lock = lock_sink_target(table)?;
        validate_maintenance_layout(table)?;
        let root = table.join(COMPACTION_STAGING);
        if !needs_work && !root.exists() {
            return Ok(None);
        }
        ensure_directories(table, Path::new(COMPACTION_STAGING))?;
        for entry in
            crate::local_io::read_dir(&root).map_err(|e| IoError::internal(e.to_string()))?
        {
            let entry = entry.map_err(|e| IoError::internal(e.to_string()))?;
            if entry
                .file_type()
                .map_err(|e| IoError::internal(e.to_string()))?
                .is_dir()
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(|id| validate_sink_run_id(id).is_ok())
            {
                reap_compaction_run(&entry.path())?;
            }
        }
        if !needs_work {
            return Ok(None);
        }
        let run_id = new_run_id();
        let staging_dir = root.join(&run_id);
        std::fs::create_dir(&staging_dir).map_err(|e| IoError::internal(e.to_string()))?;
        let lock = std::fs::File::create_new(staging_dir.join(RUN_LOCK))
            .map_err(|e| IoError::internal(e.to_string()))?;
        lock.lock_shared()
            .map_err(|e| IoError::internal(e.to_string()))?;
        Ok(Some(Self {
            table: table.to_owned(),
            run_id,
            staging_dir,
            lock,
        }))
    }
}

impl Drop for CompactionRun {
    fn drop(&mut self) {
        if let Ok(_guard) = lock_sink_target(&self.table)
            && self.lock.unlock().is_ok()
        {
            let _ = reap_compaction_run(&self.staging_dir);
        }
    }
}

pub(super) fn open_run_lock(path: &Path) -> std::io::Result<std::fs::File> {
    let marker = path.join(RUN_LOCK);
    if !marker.symlink_metadata()?.is_file() {
        return Err(std::io::Error::other("Invalid compaction lock file"));
    }
    std::fs::File::options().read(true).write(true).open(marker)
}

/// Caller holds the table lock, serializing discovery and creation. A worker that is still
/// writing holds its own shared lock even if the coordinator process or connection disappeared.
fn reap_compaction_run(dir: &Path) -> exn::Result<(), IoError> {
    match open_run_lock(dir) {
        Ok(lock) => match lock.try_lock() {
            Ok(()) => std::fs::remove_dir_all(dir)
                .map_err(|e| exn::Exn::new(IoError::internal(e.to_string()))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(()),
            Err(e) => Err(exn::Exn::new(IoError::internal(e.to_string()))),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // A crash before creating the lock can only leave an empty directory.
            match std::fs::remove_dir(dir) {
                Ok(()) => Ok(()),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
                    ) =>
                {
                    Ok(())
                }
                Err(e) => Err(exn::Exn::new(IoError::internal(e.to_string()))),
            }
        }
        Err(e) => Err(exn::Exn::new(IoError::internal(e.to_string()))),
    }
}

pub(super) fn validate_compaction_staging(table: &Path, dir: &Path) -> exn::Result<bool, IoError> {
    let root = table.join(COMPACTION_STAGING);
    if dir.parent() != Some(&root) {
        validate_staging_dir(table, dir)?;
        return Ok(false);
    }
    validate_sink_run_id(
        dir.file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| IoError::internal("Missing compaction run ID"))?,
    )?;
    if !root.symlink_metadata().is_ok_and(|m| m.is_dir())
        || !dir.symlink_metadata().is_ok_and(|m| m.is_dir())
    {
        return Err(exn::Exn::new(IoError::invalid_sql(
            "Invalid compaction staging directory",
        )));
    }
    Ok(true)
}

pub(crate) fn validate_maintenance_layout(table: &Path) -> exn::Result<(), IoError> {
    for path in [table.to_owned(), table.join("metadata"), table.join("data")] {
        match path.symlink_metadata() {
            Ok(meta) if meta.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && path == table.join("data") => {}
            _ => {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Expected a regular Iceberg directory at {}",
                    path.display()
                ))));
            }
        }
    }
    Ok(())
}

pub(crate) struct LoadedSnapshotEntries {
    pub(crate) data: Vec<TrackedManifestEntry>,
    pub(crate) deletes: Vec<TrackedManifestEntry>,
    pub(crate) manifests: Vec<ManifestListEntry>,
    pub(crate) manifest_count: usize,
}

#[derive(Clone)]
pub(crate) struct TrackedManifestEntry {
    pub(crate) entry: ManifestEntry,
    pub(crate) spec_id: i32,
    pub(crate) effective_seq: i64,
    pub(crate) legacy_mixed_manifest: bool,
    pub(crate) source_manifest: Option<usize>,
}

impl TrackedManifestEntry {
    pub(crate) fn as_tracked_file(&self) -> TrackedFile {
        TrackedFile {
            file: self.entry.data_file.clone(),
            spec_id: self.spec_id,
            sequence_number: self.effective_seq,
            legacy_mixed_manifest: self.legacy_mixed_manifest,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum FileRefKey {
    Local(PathBuf),
    Remote(String),
}
