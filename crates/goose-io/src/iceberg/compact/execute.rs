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

use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;

use super::COMPACTION_STAGING;
use super::CompactionGroupOutcome;
use super::CompactionGroupTask;
use super::CompactionRequest;
use super::CompactionStagedOutput;
use super::CompactionStrategy;
use super::DEFAULT_COMPACT_TARGET_FILE_BYTES;
use super::RUN_LOCK;
use super::open_run_lock;
use super::remote_compaction_staging_dir;
use super::validate_compaction_staging;
use super::validate_maintenance_layout;
use super::validate_output_spec;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::goose_db::GooseFragment;
use crate::goose_db::GooseWriteOptions;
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
use crate::sink::plain_encode_report;
use crate::sink::staging_dir_for;
use crate::sink::validate_sink_run_id;
use crate::spill::DiskSpillFileReader;
use crate::spill::DiskSpillFileWriter;
use crate::spill::DiskSpillRuntime;
use crate::table_source::TableSource;

type Scope<'a> = dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync + 'a;

#[derive(Clone, Copy)]
pub struct CompactionExecution<'a> {
    task: &'a CompactionGroupTask,
    strategy: CompactionStrategy,
    directions: &'a [(bool, bool)],
    parallel: Option<(usize, &'a Scope<'a>)>,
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

fn checkpoint() -> exn::Result<(), IoError> {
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

    let src = IcebergTableSource::open_for_compaction(
        format!("compact_g{}", task.group_id),
        &task.table_dir,
        meta,
        task.base_snapshot_id,
        &allowed_keys,
        credentials.clone(),
    )?;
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

    let src = IcebergTableSource::open_location_for_compaction(
        format!("compact_g{}", task.group_id),
        meta_source,
        task.base_snapshot_id,
        &allowed_keys,
        effective_creds,
    )?;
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
    GooseUpload(GooseFragment<crate::parquet_writer::Upload>),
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
                    GooseFragment::new_with_field_ids(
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
                let upload = crate::parquet_writer::ObjectWriter::open(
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
                        CompactionPartWriter::GooseUpload(GooseFragment::new_with_field_ids(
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
            parquet.set_iceberg_types(src.iceberg_fields())?;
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
                            summary.encode_report,
                        )
                    }
                    CompactionPartWriter::GooseFile(writer, path) => {
                        let (_, rows, bytes) = writer.finish()?;
                        (path, rows, bytes, plain_encode_report(rows, bytes))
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
                            summary.encode_report,
                            stats,
                        )
                    }
                    CompactionPartWriter::GooseUpload(writer) => {
                        let (mut upload, rows, len, columns) = writer.finish_with_columns()?;
                        let stats =
                            goose_file_stats(rows, schema, &columns, schema, active_schema)?;
                        let uri = crate::parquet_writer::ObjectWriter::complete(&mut upload)?;
                        (uri, len, rows, plain_encode_report(rows, len), stats)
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

struct RollingPartWriter<'a, 's> {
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

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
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

    fn flush_encoders(&mut self) -> exn::Result<(), IoError> {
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

    fn finish_all(mut self) -> exn::Result<(Vec<CompactionStagedOutput>, u64, u64), IoError> {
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
    reject_nested_fields(src.iceberg_fields())?;
    reject_nanosecond_fields(src.iceberg_fields())?;
    let schema = src.schema();
    let field_ids = src.field_ids();
    // Compacted files take the table's current `write.format.default`, whatever mix of
    // formats the inputs use.
    let format = src.write_data_format()?;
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
const MERGE_FAN_IN: usize = 8;
const BATCH_ROWS: usize = 8192;

fn compact_sorted(
    src: &IcebergTableSource,
    morsels: &[crate::IoMorsel],
    keys: &SortSpec<'_>,
    rolling: &mut RollingPartWriter<'_, '_>,
) -> exn::Result<(), IoError> {
    let budget = goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map_or(64 << 20, |n| n / 32)
        .clamp(1 << 20, 128 << 20);
    let block = budget / MERGE_FAN_IN;
    let mut scratch = None;
    let mut runs = Vec::new();
    let mut buffered = Vec::new();
    let mut bytes = 0usize;

    for morsel in morsels {
        src.read_morsel_streaming(morsel, BATCH_ROWS, budget, &mut |batch| {
            checkpoint()?;
            let batch = batch.into_compact();
            if batch.num_rows == 0 {
                return Ok(true);
            }
            let charge = batch
                .approx_memory_bytes()
                .max(batch.decoded_bytes())
                .saturating_add(batch.num_rows * size_of::<u32>());
            if !buffered.is_empty() && bytes.saturating_add(charge) > budget {
                if scratch.is_none() {
                    let dir = tempfile::tempdir().map_err(|e| IoError::transport(e.to_string()))?;
                    scratch = Some((DiskSpillRuntime::new(dir.path()), dir));
                }
                let (disk, _) = scratch.as_ref().expect("spill runtime initialized");
                runs.push(spill_sorted(disk, &mut buffered, keys, block)?);
                bytes = 0;
            }
            bytes = bytes.saturating_add(charge);
            buffered.push(batch);
            Ok(true)
        })?;
    }
    let Some((disk, _)) = &scratch else {
        if !buffered.is_empty() {
            sort_run(&mut buffered, keys, &mut |batch| rolling.write_batch(batch))?;
        }
        return Ok(());
    };
    runs.push(spill_sorted(disk, &mut buffered, keys, block)?);

    // Keep adjacent runs together in every pass. Their ordinal is the stable
    // tie breaker, including when several merge levels are necessary.
    while runs.len() > MERGE_FAN_IN {
        let mut remaining = runs.into_iter();
        runs = Vec::new();
        while remaining.len() != 0 {
            let mut group: Vec<_> = remaining.by_ref().take(MERGE_FAN_IN).collect();
            if group.len() == 1 {
                runs.push(group.pop().unwrap());
                break;
            }
            let mut output = disk.create_disk_spill_file("compact_merge")?;
            merge_runs(group, keys, &mut |batch| {
                write_blocks(&mut output, batch, block)
            })?;
            runs.push(output.finish_disk()?);
        }
    }
    merge_runs(runs, keys, &mut |batch| rolling.write_batch(batch))
}

fn spill_sorted(
    disk: &DiskSpillRuntime,
    batches: &mut Vec<RowVector>,
    keys: &SortSpec<'_>,
    block: usize,
) -> exn::Result<DiskSpillFileReader, IoError> {
    let mut file = disk.create_disk_spill_file("compact_sort")?;
    sort_run(batches, keys, &mut |batch| {
        write_blocks(&mut file, batch, block)
    })?;
    file.finish_disk()
}

fn write_blocks(
    file: &mut DiskSpillFileWriter,
    batch: &RowVector,
    block: usize,
) -> exn::Result<(), IoError> {
    if batch.num_rows > 1 && batch.decoded_bytes() > block {
        let half = batch.num_rows / 2;
        write_blocks(file, &batch.slice(0, half), block)?;
        return write_blocks(file, &batch.slice(half, batch.num_rows - half), block);
    }
    file.write_streaming_batch(batch)?;
    Ok(())
}

type Emit<'a> = dyn FnMut(&RowVector) -> exn::Result<(), IoError> + 'a;

struct SortSpec<'a> {
    columns: Vec<usize>,
    work: CompactionExecution<'a>,
    bounds: Vec<(u128, u128)>,
}

fn coordinate(value: ScalarValue) -> u128 {
    use ScalarValue::*;
    let signed = |v: i128| (v as u128) ^ (1 << 127);
    let prefix = |bytes: &[u8]| {
        let mut buf = [0; 8];
        let n = bytes.len().min(8);
        buf[..n].copy_from_slice(&bytes[..n]);
        u64::from_be_bytes(buf) as u128
    };
    match value {
        Date32(v) => signed(v.into()),
        TimestampMicros(v) => signed(v.into()),
        Decimal128(v, ..) => signed(v),
        Boolean(v) => v as u128,
        Float32(v) => coordinate(Float64(v.into())),
        Float64(v) => {
            let bits = goose_ir::types::canonical_f64_bits(v);
            (if bits >> 63 == 0 {
                bits ^ (1 << 63)
            } else {
                !bits
            }) as u128
        }
        Utf8(s) => prefix(s.as_bytes()),
        Binary(b) => prefix(&b),
        _ => value.as_integer().map_or(0, signed),
    }
}

fn curve_bounds(
    src: &IcebergTableSource,
    morsels: &[crate::IoMorsel],
    keys: &[usize],
) -> exn::Result<Vec<(u128, u128)>, IoError> {
    let files = src.try_data_files()?;
    let ids = src.field_ids();
    let mut bounds = vec![(u128::MAX, 0); keys.len()];
    for (slot, &k) in bounds.iter_mut().zip(keys) {
        let decode = |b: &std::collections::HashMap<i32, Vec<u8>>| {
            super::plan::bound(
                &src.iceberg_fields()[k],
                b.get(&ids[k])?,
                &src.schema().fields[k].data_type,
            )
            .map(coordinate)
        };
        for file in &files {
            if let (Some(lo), Some(hi)) = (decode(&file.lower_bounds), decode(&file.upper_bounds)) {
                slot.0 = slot.0.min(lo);
                slot.1 = slot.1.max(hi);
            } else {
                // One normalization domain for all runs, including imported files without stats.
                for m in morsels {
                    checkpoint()?;
                    for batch in src.read_morsel(m, BATCH_ROWS)? {
                        for (range, &col) in bounds.iter_mut().zip(keys) {
                            for r in 0..batch.num_rows {
                                let v = batch.column(col).get_scalar(r);
                                if !v.is_null() {
                                    let c = coordinate(v);
                                    range.0 = range.0.min(c);
                                    range.1 = range.1.max(c);
                                }
                            }
                        }
                    }
                }
                return Ok(bounds);
            }
        }
    }
    Ok(bounds)
}

fn curve_key(spec: &SortSpec<'_>, columns: &[FlatVector], row: usize) -> u64 {
    let n = columns.len();
    let bits = 64 / n;
    let max = u64::MAX >> (64 - bits);
    let mut axes = [0u64; 4];
    for (i, &(lo, hi)) in spec.bounds.iter().enumerate() {
        let v = coordinate(columns[i].get_scalar(row)).saturating_sub(lo);
        let width = hi.saturating_sub(lo).max(1);
        let delta = v.min(width);
        axes[i] = if let Some(x) = delta.checked_mul(max as u128) {
            (x / width) as u64
        } else {
            (delta as f64 / width as f64 * max as f64) as u64
        };
    }
    if spec.work.strategy == CompactionStrategy::Hilbert && n > 1 {
        // Skilling's axes-to-transpose transform, then Gray encode.
        let mut q = 1 << (bits - 1);
        let mut mask = 0;
        while q > 1 {
            for i in 0..n {
                if axes[i] & q != 0 {
                    axes[0] ^= q - 1;
                } else {
                    let t = (axes[0] ^ axes[i]) & (q - 1);
                    axes[0] ^= t;
                    axes[i] ^= t;
                }
            }
            q >>= 1;
        }
        for i in 1..n {
            axes[i] ^= axes[i - 1];
        }
        q = 1 << (bits - 1);
        while q > 1 {
            if axes[n - 1] & q != 0 {
                mask ^= q - 1;
            }
            q >>= 1;
        }
        for axis in &mut axes[..n] {
            *axis ^= mask;
        }
    }
    let mut index = 0;
    for bit in (0..bits).rev() {
        for axis in &axes[..n] {
            index = (index << 1) | ((axis >> bit) & 1);
        }
    }
    index
}

struct SortKeys {
    columns: Vec<FlatVector>,
    directions: Vec<(bool, bool)>,
    curve: Vec<u64>,
}

fn sort_keys(batch: &RowVector, spec: &SortSpec<'_>) -> SortKeys {
    let columns: Vec<_> = spec
        .columns
        .iter()
        .map(|&c| batch.column(c).to_flat())
        .collect();
    let curve = if spec.bounds.is_empty() {
        Vec::new()
    } else {
        (0..batch.num_rows)
            .map(|r| curve_key(spec, &columns, r))
            .collect()
    };
    SortKeys {
        columns,
        directions: spec.work.directions.to_vec(),
        curve,
    }
}

fn sort_run(
    batches: &mut Vec<RowVector>,
    columns: &SortSpec<'_>,
    emit: &mut Emit<'_>,
) -> exn::Result<(), IoError> {
    let batch =
        RowVector::concat(batches[0].schema.clone(), batches).map_err(IoError::from_vector)?;
    batches.clear();
    let keys = sort_keys(&batch, columns);
    let cmp =
        |&a: &u32, &b: &u32| compare_keys(&keys, a as usize, &keys, b as usize).then(a.cmp(&b));
    let mut order: Vec<u32> = (0..batch.num_rows as u32).collect();
    if let Some((threads, scope)) = columns.work.parallel
        && batch.num_rows > BATCH_ROWS
    {
        let parts: Vec<_> = order
            .chunks_mut(batch.num_rows.div_ceil(threads))
            .map(parking_lot::Mutex::new)
            .collect();
        scope(parts.len(), &|i| parts[i].lock().sort_unstable_by(cmp));
        // The stable sort detects and merges the already ordered slices.
        order.sort_by(cmp);
    } else {
        order.sort_unstable_by(cmp);
    }
    for indices in order.chunks(BATCH_ROWS) {
        emit(&batch.take(indices))?;
    }
    Ok(())
}

struct Head {
    run: usize,
    row: usize,
    keys: SortKeys,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_keys(&self.keys, self.row, &other.keys, other.row).then(self.run.cmp(&other.run))
    }
}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Head {}

fn merge_runs(
    files: Vec<DiskSpillFileReader>,
    keys: &SortSpec<'_>,
    emit: &mut Emit<'_>,
) -> exn::Result<(), IoError> {
    let mut heap = BinaryHeap::new();
    let mut blocks = Vec::new();
    for (run, file) in files.iter().enumerate() {
        let batch = file.read_batch(0)?;
        heap.push(Reverse(Head {
            run,
            row: 0,
            keys: sort_keys(&batch, keys),
        }));
        blocks.push(batch);
    }
    let mut next = [1; MERGE_FAN_IN];
    let mut start = [0; MERGE_FAN_IN];
    let mut order = Vec::with_capacity(BATCH_ROWS);
    while !heap.is_empty() {
        checkpoint()?;
        let mut counts = [0; MERGE_FAN_IN];
        let mut depleted = None;
        while order.len() < BATCH_ROWS {
            let mut head = heap.peek_mut().unwrap();
            let run = head.0.run;
            counts[run] += 1;
            order.push(run as u32);
            if head.0.row + 1 == blocks[run].num_rows {
                std::collections::binary_heap::PeekMut::pop(head);
                depleted = Some(run);
                break;
            }
            head.0.row += 1;
        }
        // Each input contributed a contiguous prefix. Gather those prefixes
        // column-wise, then apply the heap permutation without boxing rows.
        let mut pieces = Vec::with_capacity(files.len());
        let mut offsets = [0u32; MERGE_FAN_IN];
        let mut total = 0;
        for (run, batch) in blocks.iter().enumerate() {
            if counts[run] != 0 {
                pieces.push(batch.slice(start[run], counts[run]));
                start[run] += counts[run];
                offsets[run] = total;
                total += counts[run] as u32;
            }
        }
        if pieces.len() == 1 {
            emit(&pieces[0])?;
        } else {
            for slot in &mut order {
                let pos = &mut offsets[*slot as usize];
                *slot = *pos;
                *pos += 1;
            }
            let rows = RowVector::concat(pieces[0].schema.clone(), &pieces)
                .map_err(IoError::from_vector)?;
            emit(&rows.take(&order))?;
        }
        order.clear();
        if let Some(run) = depleted
            && next[run] < files[run].num_batches()
        {
            blocks[run] = files[run].read_batch(next[run])?;
            next[run] += 1;
            start[run] = 0;
            heap.push(Reverse(Head {
                run,
                row: 0,
                keys: sort_keys(&blocks[run], keys),
            }));
        }
    }
    Ok(())
}

fn compare_keys(left: &SortKeys, a: usize, right: &SortKeys, b: usize) -> Ordering {
    if !left.curve.is_empty() {
        let cmp = left.curve[a].cmp(&right.curve[b]);
        if !cmp.is_eq() {
            return cmp;
        }
    }
    left.columns
        .iter()
        .zip(&right.columns)
        .enumerate()
        .map(|(i, (l, r))| {
            let (desc, last) = left.directions.get(i).copied().unwrap_or_default();
            let cmp = compare_flat_at(l, a, r, b);
            let reverse = if l.is_null(a) || r.is_null(b) {
                last
            } else {
                desc
            };
            if reverse { cmp.reverse() } else { cmp }
        })
        .find(|c| !c.is_eq())
        .unwrap_or(Ordering::Equal)
}

#[inline]
fn compare_flat_at(left: &FlatVector, a: usize, right: &FlatVector, b: usize) -> Ordering {
    use FlatVector::*;
    match (left.is_null(a), right.is_null(b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        _ => {}
    }
    match (left, right) {
        (Boolean { values: l, .. }, Boolean { values: r, .. }) => l.is_set(a).cmp(&r.is_set(b)),
        (Int8 { values: l, .. }, Int8 { values: r, .. }) => l[a].cmp(&r[b]),
        (Int16 { values: l, .. }, Int16 { values: r, .. }) => l[a].cmp(&r[b]),
        (Int32 { values: l, .. }, Int32 { values: r, .. }) => l[a].cmp(&r[b]),
        (Int64 { values: l, .. }, Int64 { values: r, .. }) => l[a].cmp(&r[b]),
        (UInt8 { values: l, .. }, UInt8 { values: r, .. }) => l[a].cmp(&r[b]),
        (UInt16 { values: l, .. }, UInt16 { values: r, .. }) => l[a].cmp(&r[b]),
        (UInt32 { values: l, .. }, UInt32 { values: r, .. }) => l[a].cmp(&r[b]),
        (UInt64 { values: l, .. }, UInt64 { values: r, .. }) => l[a].cmp(&r[b]),
        (Date32 { values: l, .. }, Date32 { values: r, .. }) => l[a].cmp(&r[b]),
        (TimestampMicros { values: l, .. }, TimestampMicros { values: r, .. }) => l[a].cmp(&r[b]),
        (Decimal128 { values: l, .. }, Decimal128 { values: r, .. }) => l[a].cmp(&r[b]),
        (Float32 { values: l, .. }, Float32 { values: r, .. }) => {
            let canonical = |v| f32::from_bits(goose_ir::types::canonical_f32_bits(v));
            canonical(l[a]).total_cmp(&canonical(r[b]))
        }
        (Float64 { values: l, .. }, Float64 { values: r, .. }) => {
            let canonical = |v| f64::from_bits(goose_ir::types::canonical_f64_bits(v));
            canonical(l[a]).total_cmp(&canonical(r[b]))
        }
        (
            Utf8 {
                views: l,
                buffers: lb,
                ..
            },
            Utf8 {
                views: r,
                buffers: rb,
                ..
            },
        ) => l[a].as_bytes(lb).cmp(r[b].as_bytes(rb)),
        (
            Binary {
                views: l,
                buffers: lb,
                ..
            },
            Binary {
                views: r,
                buffers: rb,
                ..
            },
        ) => l[a].0.cmp_view(&r[b].0, lb, rb),
        (
            Variant {
                slices: l,
                arena: la,
                ..
            },
            Variant {
                slices: r,
                arena: ra,
                ..
            },
        ) => l[a]
            .as_variant(la.as_slice())
            .cmp(&r[b].as_variant(ra.as_slice())),
        _ => unreachable!("all compaction runs share a schema"),
    }
}
