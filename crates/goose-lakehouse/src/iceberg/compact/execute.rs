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

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::ScalarValue;
use goose_vector::RowVector;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::goose_db::GooseFragment;
use crate::goose_db::GooseWriteOptions;
use crate::iceberg::compact::COMPACTION_STAGING;
use crate::iceberg::compact::CompactionGroupOutcome;
use crate::iceberg::compact::CompactionGroupTask;
use crate::iceberg::compact::CompactionRequest;
use crate::iceberg::compact::CompactionStagedOutput;
use crate::iceberg::compact::CompactionStrategy;
use crate::iceberg::compact::DEFAULT_COMPACT_TARGET_FILE_BYTES;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::RUN_LOCK;
use crate::iceberg::compact::SnapshotPin;
use crate::iceberg::compact::open_run_lock;
use crate::iceberg::compact::remote_compaction_staging_dir;
use crate::iceberg::compact::sort::SortSpec;
use crate::iceberg::compact::sort::compact_sorted;
use crate::iceberg::compact::sort::curve_bounds;
use crate::iceberg::compact::validate_compaction_staging;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::validate_output_spec;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::reject_nanosecond_fields;
use crate::iceberg::metadata::reject_nested_fields;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::data_file_key;
use crate::iceberg::writer::compute_parquet_footer_stats_from_metadata;
use crate::iceberg::writer::goose_file_stats;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::staging_dir_for;
use crate::sink::validate_sink_run_id;
use crate::table_source::TableSource;

type Scope<'a> = dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync + 'a;

#[derive(Clone, Copy)]
pub struct CompactionExecution<'a> {
    task: &'a CompactionGroupTask,
    pub(crate) strategy: CompactionStrategy,
    pub(crate) directions: &'a [(bool, bool)],
    pub(crate) parallel: Option<(usize, &'a Scope<'a>)>,
}

impl<'a> From<&'a CompactionGroupTask> for CompactionExecution<'a> {
    fn from(task: &'a CompactionGroupTask) -> Self {
        Self {
            task,
            strategy: CompactionStrategy::Cluster,
            directions: &[],
            parallel: None,
        }
    }
}

impl<'a> From<&'a CompactionRequest> for CompactionExecution<'a> {
    fn from(request: &'a CompactionRequest) -> Self {
        Self {
            task: request,
            strategy: request.strategy,
            directions: &request.directions,
            parallel: None,
        }
    }
}

impl<'a> CompactionExecution<'a> {
    pub fn parallel(mut self, threads: usize, scope: &'a Scope<'a>) -> Self {
        self.parallel = (threads > 1).then_some((threads, scope));
        self
    }
}

pub(crate) fn checkpoint() -> exn::Result<(), IoError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || goose_vector::ScanByteBudget::current()
            .read_cancellation()
            .is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire))
    {
        exn::bail!(IoError::new(
            goose_ir::ErrorCode::Cancelled,
            "Compaction cancelled"
        ));
    }
    Ok(())
}

pub fn execute_managed_compaction_group(
    task: &CompactionRequest,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let creds = StorageCredentials::from_wire_entries(task.storage_credentials.clone())?;
    execute_managed_compaction_group_with_credentials(task, &creds)
}

pub(crate) fn execute_managed_compaction_group_with_credentials(
    task: &CompactionRequest,
    credentials: &StorageCredentials,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    if is_remote_uri(&task.location()) {
        return execute_compaction_group_location(task, credentials);
    }
    if !validate_compaction_staging(&task.table_dir, &task.staging_dir)? {
        return Err(exn::Exn::new(IoError::internal(
            "Worker compaction requires an active coordinator staging directory",
        )));
    }
    execute_local(task.into(), credentials)
}

/// Executes one bin-packed compaction group: scans the input files (applying schema evolution
/// and stripping all position deletes, equality deletes, and v3 Puffin deletion vectors),
/// optionally sorts within the partition, and writes data file(s) in the table's
/// `write.format.default` into `task.staging_dir`: adaptive `ZSTD(3)` Parquet with exact
/// `PARQUET:field_id`s, or `.goose` files whose field IDs are the Iceberg field IDs.
pub fn execute_compaction_group(
    task: &CompactionGroupTask,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    execute_local(task.into(), &StorageCredentials::default())
}

fn execute_local(
    work: CompactionExecution<'_>,
    credentials: &StorageCredentials,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let task = work.task;
    let t0 = Instant::now();
    credentials
        .location_policy()
        .check_concrete_read_path(&task.table_dir.to_string_lossy())?;
    credentials
        .location_policy()
        .check_maintain_path(&task.staging_dir.to_string_lossy())?;
    validate_maintenance_layout(&task.table_dir)?;
    validate_sink_run_id(&task.run_id)?;
    let managed = validate_compaction_staging(&task.table_dir, &task.staging_dir)?;
    // Each worker retains its own shared lock until its writes are finished, even if
    // the coordinator disconnects. The reaper uses an exclusive lock on this inode.
    let _run_lock = if managed {
        let lock =
            open_run_lock(&task.staging_dir).map_err(|e| IoError::internal(e.to_string()))?;
        lock.try_lock_shared()
            .map_err(|e| IoError::internal(format!("Compaction run has ended: {e}")))?;
        if !task.staging_dir.join(RUN_LOCK).exists() {
            return Err(exn::Exn::new(IoError::internal("Compaction run has ended")));
        }
        Some(lock)
    } else {
        None
    };
    let expected = if managed {
        task.table_dir.join(COMPACTION_STAGING).join(&task.run_id)
    } else {
        staging_dir_for(&task.table_dir, &task.run_id)
    };
    if task.staging_dir != expected {
        return Err(exn::Exn::new(IoError::internal(
            "Compaction staging directory does not match the run",
        )));
    }
    // The plan pins the metadata it was made from. A catalog-managed table names its
    // metadata files after the catalog's commits, so listing `metadata/` cannot find them.
    let meta = match task.base_metadata_location.as_deref() {
        Some(location) => {
            credentials
                .location_policy()
                .check_concrete_read_path(location)?;
            IcebergTableMetadata::load_from_file(&local_path_from_location(location)?)?
        }
        None => {
            let meta_dir = task.table_dir.join("metadata");
            credentials
                .location_policy()
                .check_concrete_read_path(&meta_dir.to_string_lossy())?;
            let Some((_, meta_path)) = crate::iceberg::metadata::discover_local_metadata_checked(
                &meta_dir,
                &credentials.location_policy().local,
            )?
            else {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "No Iceberg table found at {}",
                    task.table_dir.display()
                ))));
            };
            credentials
                .location_policy()
                .check_concrete_read_path(&meta_path.to_string_lossy())?;
            IcebergTableMetadata::load_from_file(&meta_path)?
        }
    };
    validate_output_spec(&meta, task.partition_spec_id)?;
    let allowed_keys: HashSet<PathBuf> = task
        .input_file_paths
        .iter()
        .map(|fp| data_file_key(&task.table_dir, Some(&meta.location), fp))
        .collect();

    let lh = crate::LakehouseGlobalContext::of(&crate::object_store::ambient_host());
    let src = if let Some(pin) = SnapshotPin::find(&lh, &meta, task.base_snapshot_id, credentials) {
        let keys: Vec<_> = allowed_keys
            .iter()
            .cloned()
            .map(FileRefKey::Local)
            .collect();
        pin.index.source(
            &meta,
            &task.table_dir,
            task.base_snapshot_id,
            &keys,
            credentials,
        )?
    } else {
        IcebergTableSource::open_for_compaction(
            format!("compact_g{}", task.group_id),
            &task.table_dir,
            meta,
            task.base_snapshot_id,
            &allowed_keys,
            credentials.clone(),
        )?
    };
    if allowed_keys.len() != task.input_file_paths.len()
        || src.try_data_files()?.len() != allowed_keys.len()
    {
        return Err(exn::Exn::new(IoError::internal(
            "Compaction inputs must be distinct live files in the base snapshot",
        )));
    }

    std::fs::create_dir_all(&task.staging_dir).map_err(|e| {
        IoError::internal(format!(
            "Failed to create compaction staging dir {}: {e}",
            task.staging_dir.display()
        ))
    })?;

    let mut sink = PartOutputSink::Local { task };
    execute_compaction_pipeline(&src, work, &mut sink, t0)
}

/// Executes one compaction group for a local or remote Iceberg table. For remote object-storage
/// tables, workers upload compacted Parquet files directly to object storage under
/// `data/compact-{base_snapshot_id}-{run_id}/` along with precomputed footer stats and delete
/// their local temporary files immediately so Coordinator never reads worker-local `/tmp`.
pub fn execute_compaction_group_location<'a>(
    request: impl Into<CompactionExecution<'a>>,
    credentials: &StorageCredentials,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let work = request.into();
    let task = work.task;
    let location = task.location();
    if !is_remote_uri(&location) {
        return execute_local(work, credentials);
    }

    let t0 = Instant::now();
    validate_sink_run_id(&task.run_id)?;
    let expected = remote_compaction_staging_dir(&task.run_id);
    if task.staging_dir != expected {
        return Err(exn::Exn::new(IoError::internal(
            "Remote compaction staging directory does not match the run",
        )));
    }
    let effective_creds = if !credentials.is_empty() || task.storage_credentials.is_empty() {
        credentials.clone()
    } else {
        StorageCredentials::from_wire_entries(task.storage_credentials.clone())?
            .with_location_policy(credentials.location_policy().clone())
    };

    let opendal = Arc::new(OpenDalObjectStore::from_uri_for_maintain(
        &location,
        effective_creds.clone(),
    )?);
    let (meta_source, meta) = if let Some(meta_loc) = task.base_metadata_location.as_deref() {
        if !is_remote_uri(meta_loc) {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg compaction cannot read local base_metadata_location"
            ));
        }
        let obj_store: Arc<dyn crate::ObjectStore> =
            Arc::clone(&opendal) as Arc<dyn crate::ObjectStore>;
        (
            meta_loc,
            crate::iceberg::metadata::IcebergTableMetadata::load_from_store(&obj_store, meta_loc)?,
        )
    } else {
        let Some((_, _, meta)) = find_latest_metadata_location_in_store(&opendal, &location)?
        else {
            return Err(exn::Exn::new(IoError::table_not_found(format!(
                "No Iceberg table found at '{}'",
                redact_uri(&location)
            ))));
        };
        (location.as_str(), meta)
    };
    if !is_remote_uri(&meta.location) {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg table metadata cannot point to a local location"
        ));
    }
    validate_output_spec(&meta, task.partition_spec_id)?;
    let active_schema = meta.current_schema()?.clone();
    let allowed_keys: HashSet<String> = task
        .input_file_paths
        .iter()
        .map(|fp| {
            crate::iceberg::metadata::resolve_checked_iceberg_location(
                Path::new(""),
                Some(&meta.location),
                fp,
                effective_creds.location_policy(),
            )
        })
        .collect::<exn::Result<HashSet<String>, IoError>>()?;

    let lh = crate::LakehouseGlobalContext::of(&crate::object_store::ambient_host());
    let src =
        if let Some(pin) = SnapshotPin::find(&lh, &meta, task.base_snapshot_id, &effective_creds) {
            let keys: Vec<_> = allowed_keys
                .iter()
                .cloned()
                .map(FileRefKey::Remote)
                .collect();
            pin.index.source(
                &meta,
                Path::new(""),
                task.base_snapshot_id,
                &keys,
                &effective_creds,
            )?
        } else {
            IcebergTableSource::open_location_for_compaction(
                format!("compact_g{}", task.group_id),
                meta_source,
                task.base_snapshot_id,
                &allowed_keys,
                effective_creds,
            )?
        };
    if allowed_keys.len() != task.input_file_paths.len()
        || src.try_data_files()?.len() != allowed_keys.len()
    {
        return Err(exn::Exn::new(IoError::internal(
            "Compaction inputs must be distinct live files in the base snapshot",
        )));
    }

    let uploaded_guard = RemoteCommitArtifacts::new(Arc::clone(&opendal));
    let mut sink = PartOutputSink::Remote {
        task,
        opendal,
        table_location: &meta.location,
        schema: src.schema(),
        active_schema: &active_schema,
        uploaded_guard,
    };
    let outcome = execute_compaction_pipeline(&src, work, &mut sink, t0)?;

    // Ownership of uploaded remote files transfers to Coordinator commit / abort cleanup.
    if let PartOutputSink::Remote {
        mut uploaded_guard, ..
    } = sink
    {
        uploaded_guard.disarm();
    }
    Ok(outcome)
}

enum PartOutputSink<'a> {
    Local {
        task: &'a CompactionGroupTask,
    },
    Remote {
        task: &'a CompactionGroupTask,
        opendal: Arc<OpenDalObjectStore>,
        table_location: &'a str,
        schema: &'a goose_ir::Schema,
        active_schema: &'a IcebergSchema,
        uploaded_guard: RemoteCommitArtifacts,
    },
}

/// A compacted data file being written in the table's `write.format.default`.
enum CompactionPartWriter {
    Parquet(Box<AdaptiveParquetWriter>),
    GooseFile(GooseFragment<std::fs::File>, PathBuf),
    GooseUpload(GooseFragment<crate::opendal_store::upload::Upload>),
}

impl CompactionPartWriter {
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        match self {
            Self::Parquet(w) => w.write_batch(batch),
            Self::GooseFile(w, _) => w.write_batch(batch),
            Self::GooseUpload(w) => w.write_batch(batch),
        }
    }

    fn estimated_bytes_written(&mut self) -> u64 {
        match self {
            Self::Parquet(w) => w.estimated_bytes_written(),
            Self::GooseFile(w, _) => w.estimated_bytes_written(),
            Self::GooseUpload(w) => w.estimated_bytes_written(),
        }
    }
}

/// `.goose` write settings derived from the compaction encoder, keeping the native stripe and
/// column chunk sizes.
fn goose_options(task: &CompactionGroupTask) -> GooseWriteOptions {
    GooseWriteOptions::from_sink_options(&goose_ir::SinkOptions {
        target_row_group_bytes: None,
        target_column_chunk_bytes: None,
        ..task.encoder.to_sink_options()
    })
}

fn parquet_options(task: &CompactionGroupTask, field_ids: &[i32]) -> AdaptiveEncoderConfig {
    let mut encoder = task.encoder.clone();
    // Rewrites materialize v3 row IDs that inserts can inherit from the manifest.
    // IDs are unique and usually consecutive, so a dictionary stores every value.
    if field_ids.contains(&ROW_ID) {
        encoder
            .column_encodings
            .entry("_row_id".into())
            .or_insert_with(|| "delta_binary_packed".into());
    }
    encoder
}

impl<'a> PartOutputSink<'a> {
    fn task(&self) -> &'a CompactionGroupTask {
        match self {
            Self::Local { task } | Self::Remote { task, .. } => task,
        }
    }

    fn open_writer(
        &mut self,
        src: &IcebergTableSource,
        field_ids: &[i32],
        format: IcebergDataFormat,
        seq: usize,
    ) -> exn::Result<(CompactionPartWriter, String), IoError> {
        let task = self.task();
        let schema = src.schema();
        let rel = format!(
            "part-{}-w{}-g{}-{seq:05}.{}",
            task.run_id,
            task.worker_id,
            task.group_id,
            format.extension()
        );
        let mut writer = match (self, format) {
            (Self::Local { task }, IcebergDataFormat::Parquet) => {
                let staged_path = task.staging_dir.join(&rel);
                let w = AdaptiveParquetWriter::new_with_field_ids(
                    &staged_path,
                    schema,
                    parquet_options(task, field_ids),
                    Some(field_ids),
                )?;
                CompactionPartWriter::Parquet(Box::new(w.require_new_file()))
            }
            (Self::Local { task }, IcebergDataFormat::Goose) => {
                let staged_path = task.staging_dir.join(&rel);
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&staged_path)
                    .map_err(|e| {
                        IoError::internal(format!(
                            "Failed to create compaction file {}: {e}",
                            staged_path.display()
                        ))
                    })?;
                CompactionPartWriter::GooseFile(
                    GooseFragment::new_with_field_ids_in(
                        &src.io,
                        file,
                        schema,
                        &goose_options(task),
                        field_ids,
                    )?,
                    staged_path,
                )
            }
            (
                Self::Remote {
                    opendal,
                    table_location,
                    uploaded_guard,
                    ..
                },
                format,
            ) => {
                let data_rel = format!(
                    "data/compact-{}-{}/{rel}",
                    task.base_snapshot_id, task.run_id
                );
                let data_uri = child_uri(table_location, &data_rel);
                // A failed upload may still have stored the object.
                uploaded_guard.push(data_uri.clone());
                let upload = crate::opendal_store::upload::ObjectWriter::open(
                    Arc::clone(opendal),
                    data_uri,
                    false,
                    None,
                    None,
                    None,
                )?;
                match format {
                    IcebergDataFormat::Parquet => {
                        CompactionPartWriter::Parquet(Box::new(AdaptiveParquetWriter::new_remote(
                            upload,
                            schema,
                            parquet_options(task, field_ids),
                            Some(field_ids),
                        )?))
                    }
                    IcebergDataFormat::Goose => {
                        CompactionPartWriter::GooseUpload(GooseFragment::new_with_field_ids_in(
                            &src.io,
                            upload,
                            schema,
                            &goose_options(task),
                            field_ids,
                        )?)
                    }
                }
            }
        };
        if let CompactionPartWriter::Parquet(parquet) = &mut writer {
            parquet.transform_arrow_schema(|plan, schema| {
                crate::iceberg::nested_parquet::apply_iceberg_types_to_arrow_schema(
                    plan,
                    schema,
                    src.iceberg_fields(),
                )
            })?;
        }
        Ok((writer, rel))
    }

    fn finish_writer(
        &mut self,
        writer: CompactionPartWriter,
        rel: String,
    ) -> exn::Result<CompactionStagedOutput, IoError> {
        match self {
            Self::Local { .. } => {
                let (staged_path, rows_written, bytes_written, encode_report) = match writer {
                    CompactionPartWriter::Parquet(writer) => {
                        let summary = writer.finish()?;
                        (
                            summary.path,
                            summary.rows_written,
                            summary.bytes_written,
                            Some(summary.encode_report),
                        )
                    }
                    CompactionPartWriter::GooseFile(writer, path) => {
                        let (_, rows, bytes) = writer.finish()?;
                        (path, rows, bytes, None)
                    }
                    CompactionPartWriter::GooseUpload(_) => {
                        exn::bail!(IoError::internal("Expected a local compaction file"))
                    }
                };
                Ok(CompactionStagedOutput {
                    staged_path,
                    relative_name: rel,
                    rows_written,
                    bytes_written,
                    encode_report,
                    remote_uri: None,
                    footer_stats: None,
                })
            }
            Self::Remote {
                task,
                schema,
                active_schema,
                ..
            } => {
                let (data_uri, file_len, rows_written, encode_report, footer_stats) = match writer {
                    CompactionPartWriter::Parquet(writer) => {
                        let (uri, summary, metadata) = writer.finish_remote()?;
                        let stats = compute_parquet_footer_stats_from_metadata(
                            &metadata,
                            schema,
                            active_schema,
                        )?;
                        (
                            uri,
                            summary.bytes_written,
                            summary.rows_written,
                            Some(summary.encode_report),
                            stats,
                        )
                    }
                    CompactionPartWriter::GooseUpload(writer) => {
                        let (mut upload, rows, len, columns) = writer.finish_with_columns()?;
                        let stats =
                            goose_file_stats(rows, schema, &columns, schema, active_schema)?;
                        let uri =
                            crate::opendal_store::upload::ObjectWriter::complete(&mut upload)?;
                        (uri, len, rows, None, stats)
                    }
                    CompactionPartWriter::GooseFile(..) => {
                        exn::bail!(IoError::internal("Expected a remote compaction file"))
                    }
                };
                Ok(CompactionStagedOutput {
                    staged_path: task.staging_dir.join(&rel),
                    relative_name: rel,
                    rows_written,
                    bytes_written: file_len,
                    encode_report,
                    remote_uri: Some(data_uri),
                    footer_stats: Some(footer_stats),
                })
            }
        }
    }
}

pub(crate) struct RollingPartWriter<'a, 's> {
    src: &'a IcebergTableSource,
    field_ids: &'a [i32],
    format: IcebergDataFormat,
    target_file_size_bytes: u64,
    sink: &'a mut PartOutputSink<'s>,
    active: Option<(CompactionPartWriter, String)>,
    file_seq: usize,
    outputs: Vec<CompactionStagedOutput>,
    total_rows: u64,
    total_bytes: u64,
    parallel: Option<(usize, &'a Scope<'a>)>,
    pending: Vec<goose_vector::SinkEncodeTask>,
    rows_per_part: u64,
    part_rows: u64,
    split_keys: Vec<usize>,
    last_key: Vec<ScalarValue>,
}

impl<'a, 's> RollingPartWriter<'a, 's> {
    fn new(
        src: &'a IcebergTableSource,
        field_ids: &'a [i32],
        format: IcebergDataFormat,
        target_file_size_bytes: u64,
        sink: &'a mut PartOutputSink<'s>,
    ) -> Self {
        // Keep remote files bounded even when no explicit roll size is configured.
        let target_file_size_bytes = match sink {
            PartOutputSink::Remote { .. } if target_file_size_bytes == 0 => {
                DEFAULT_COMPACT_TARGET_FILE_BYTES
            }
            _ => target_file_size_bytes,
        };
        Self {
            src,
            field_ids,
            format,
            target_file_size_bytes,
            sink,
            active: None,
            file_seq: 0,
            outputs: Vec::new(),
            total_rows: 0,
            total_bytes: 0,
            parallel: None,
            pending: Vec::new(),
            rows_per_part: 0,
            part_rows: 0,
            split_keys: Vec::new(),
            last_key: Vec::new(),
        }
    }

    pub(crate) fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        checkpoint()?;
        let mut start = 0;
        while start < batch.num_rows {
            if self.active.is_none() {
                self.active = Some(self.sink.open_writer(
                    self.src,
                    self.field_ids,
                    self.format,
                    self.file_seq,
                )?);
                self.file_seq += 1;
            }
            let mut end = batch.num_rows;
            if self.rows_per_part > 0 {
                end = end.min(start + self.rows_per_part.saturating_sub(self.part_rows) as usize);
                // Never split a run of equal clustering keys, even across merge blocks.
                if !self.split_keys.is_empty() {
                    let key = |r| {
                        self.split_keys
                            .iter()
                            .map(|&k| batch.column(k).get_scalar(r))
                            .collect::<Vec<_>>()
                    };
                    if end > start {
                        self.last_key = key(end - 1);
                    }
                    while end < batch.num_rows && key(end) == self.last_key {
                        end += 1;
                    }
                }
            }
            let (w, _) = self.active.as_mut().unwrap();
            if end > start {
                let piece = batch.slice(start, end - start);
                self.part_rows += piece.num_rows as u64;
                if let (Some(_), CompactionPartWriter::Parquet(writer)) = (self.parallel, &mut *w) {
                    self.pending.extend(writer.prepare_shared_batch(&piece)?);
                } else {
                    w.write_batch(&piece)?;
                }
            }
            if end < batch.num_rows
                || (self.rows_per_part == 0
                    && self.target_file_size_bytes > 0
                    && w.estimated_bytes_written() >= self.target_file_size_bytes)
            {
                let (w, rel) = self.active.take().unwrap();
                self.finalize_part(w, rel)?;
                self.part_rows = 0;
            } else if self.parallel.is_some_and(|(n, _)| self.pending.len() >= n) {
                self.flush_encoders()?;
            }
            start = end;
        }
        Ok(())
    }

    pub(crate) fn flush_encoders(&mut self) -> exn::Result<(), IoError> {
        if !self.pending.is_empty() {
            let (_, scope) = self.parallel.unwrap();
            let count = self.pending.len();
            // Tickets append in creation order. Claim in execution order so
            // even a single available driver always makes progress.
            let tasks = parking_lot::Mutex::new(std::mem::take(&mut self.pending).into_iter());
            let error = parking_lot::Mutex::new(None);
            scope(count, &|_| {
                let task = tasks.lock().next().unwrap();
                if let Err(e) = task() {
                    error.lock().get_or_insert(e);
                }
            });
            if let Some(e) = error.into_inner() {
                return Err(e);
            }
        }
        Ok(())
    }

    fn finalize_part(
        &mut self,
        writer: CompactionPartWriter,
        rel: String,
    ) -> exn::Result<(), IoError> {
        self.flush_encoders()?;
        let out = self.sink.finish_writer(writer, rel)?;
        self.total_rows += out.rows_written;
        self.total_bytes += out.bytes_written;
        self.outputs.push(out);
        Ok(())
    }

    pub(crate) fn finish_all(
        mut self,
    ) -> exn::Result<(Vec<CompactionStagedOutput>, u64, u64), IoError> {
        if let Some((w, rel)) = self.active.take() {
            self.finalize_part(w, rel)?;
        }
        Ok((self.outputs, self.total_rows, self.total_bytes))
    }
}

fn execute_compaction_pipeline(
    src: &IcebergTableSource,
    work: CompactionExecution<'_>,
    sink: &mut PartOutputSink<'_>,
    t0: Instant,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let task = work.task;
    checkpoint()?;
    // Opening the source reloads metadata after the worker validates the output spec.
    reject_nanosecond_fields(src.iceberg_fields())?;
    let schema = src.schema();
    let field_ids = src.field_ids();
    // Compacted files take the table's current `write.format.default`, whatever mix of
    // formats the inputs use.
    let format = src.write_data_format()?;
    if format == IcebergDataFormat::Goose {
        reject_nested_fields(src.iceberg_fields())?;
    }
    let (morsels, _) = src.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 65_536))?;
    let mut rolling =
        RollingPartWriter::new(src, &field_ids, format, task.target_file_size_bytes, sink);

    rolling.parallel = work.parallel;
    if !task.sort_by.is_empty() || work.parallel.is_some() {
        let files = src.try_data_files()?;
        let bytes = files
            .iter()
            .map(|f| f.file_size_in_bytes.max(0) as u64)
            .sum::<u64>();
        let rows = files
            .iter()
            .map(|f| f.record_count.max(0) as u64)
            .sum::<u64>();
        let parts = bytes.div_ceil(task.target_file_size_bytes.max(1)).max(1);
        rolling.rows_per_part = rows.div_ceil(parts).max(1);
    }
    if task.sort_by.is_empty() {
        for morsel in &morsels {
            for batch in src.read_morsel(morsel, 8192)? {
                let compact = batch.compact();
                rolling.write_batch(&compact)?;
            }
        }
    } else {
        let sort_indices: Vec<usize> = task
            .sort_by
            .iter()
            .map(|c| {
                schema
                    .index_of(c)
                    .ok_or_else(|| IoError::internal(format!("Unknown sort column '{c}'")))
            })
            .collect::<Result<_, _>>()?;
        let curve = matches!(
            work.strategy,
            CompactionStrategy::ZOrder | CompactionStrategy::Hilbert
        );
        let bounds = if curve {
            if !(1..=4).contains(&sort_indices.len()) {
                exn::bail!(IoError::invalid_sql("Invalid curve dimension"));
            }
            curve_bounds(src, &morsels, &sort_indices)?
        } else {
            rolling.split_keys.clone_from(&sort_indices);
            Vec::new()
        };
        let spec = SortSpec {
            columns: sort_indices,
            work,
            bounds,
        };
        compact_sorted(src, &morsels, &spec, &mut rolling)?;
    }

    let (outputs, total_rows, total_bytes) = rolling.finish_all()?;
    Ok(CompactionGroupOutcome {
        group_id: task.group_id,
        worker_id: task.worker_id,
        staging_dir: task.staging_dir.clone(),
        outputs,
        rows_written: total_rows,
        bytes_written: total_bytes,
        elapsed_ms: t0.elapsed().as_secs_f64() * 1000.0,
    })
}

// Reserve room for the input window, concatenation, sort keys and writer.
// A merge holds at most one decoded block per input plus the output block.
