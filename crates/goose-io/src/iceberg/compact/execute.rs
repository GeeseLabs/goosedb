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
use goose_vector::RowVector;

use super::COMPACTION_STAGING;
use super::CompactionGroupOutcome;
use super::CompactionGroupTask;
use super::CompactionStagedOutput;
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
use crate::iceberg::metadata::reject_nested_fields;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::data_file_key;
use crate::iceberg::writer::compute_parquet_footer_stats_from_metadata;
use crate::iceberg::writer::goose_file_stats;
use crate::iceberg::writer::load_existing_metadata_version;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::plain_encode_report;
use crate::sink::staging_dir_for;
use crate::sink::validate_sink_run_id;
use crate::table_source::TableSource;

pub fn execute_managed_compaction_group(
    task: &CompactionGroupTask,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    if is_remote_uri(&task.location()) {
        let creds = StorageCredentials::from_wire_entries(task.storage_credentials.clone())?;
        return execute_compaction_group_location(task, &creds);
    }
    if !validate_compaction_staging(&task.table_dir, &task.staging_dir)? {
        return Err(exn::Exn::new(IoError::internal(
            "Worker compaction requires an active coordinator staging directory",
        )));
    }
    execute_compaction_group(task)
}

/// Executes one bin-packed compaction group: scans the input files (applying schema evolution
/// and stripping all position deletes, equality deletes, and v3 Puffin deletion vectors),
/// optionally sorts within the partition, and writes data file(s) in the table's
/// `write.format.default` into `task.staging_dir`: adaptive `ZSTD(3)` Parquet with exact
/// `PARQUET:field_id`s, or `.goose` files whose field IDs are the Iceberg field IDs.
pub fn execute_compaction_group(
    task: &CompactionGroupTask,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let t0 = Instant::now();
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
            IcebergTableMetadata::load_from_file(&local_path_from_location(location)?)?
        }
        None => {
            let Some((_, _, meta)) = load_existing_metadata_version(&task.table_dir)? else {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "No Iceberg table found at {}",
                    task.table_dir.display()
                ))));
            };
            meta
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
    execute_compaction_pipeline(&src, task, &mut sink, t0)
}

/// Executes one compaction group for a local or remote Iceberg table. For remote object-storage
/// tables, workers upload compacted Parquet files directly to object storage under
/// `data/compact-{base_snapshot_id}-{run_id}/` along with precomputed footer stats and delete
/// their local temporary files immediately so Coordinator never reads worker-local `/tmp`.
pub fn execute_compaction_group_location(
    task: &CompactionGroupTask,
    credentials: &StorageCredentials,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    let location = task.location();
    if !is_remote_uri(&location) {
        return execute_compaction_group(task);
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

    let opendal = Arc::new(OpenDalObjectStore::from_uri(
        &location,
        effective_creds.clone(),
    )?);
    let (meta_source, meta) = if let Some(meta_loc) = task.base_metadata_location.as_deref() {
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
    validate_output_spec(&meta, task.partition_spec_id)?;
    let active_schema = meta.current_schema()?.clone();
    let allowed_keys: HashSet<String> = task
        .input_file_paths
        .iter()
        .map(|fp| resolve_iceberg_location(Path::new(""), Some(&meta.location), fp))
        .collect();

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
    let outcome = execute_compaction_pipeline(&src, task, &mut sink, t0)?;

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

impl PartOutputSink<'_> {
    fn task(&self) -> &CompactionGroupTask {
        match self {
            Self::Local { task } | Self::Remote { task, .. } => task,
        }
    }

    fn open_writer(
        &self,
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
                    ..
                },
                format,
            ) => {
                let data_rel = format!(
                    "data/compact-{}-{}/{rel}",
                    task.base_snapshot_id, task.run_id
                );
                let upload = crate::parquet_writer::ObjectWriter::open(
                    Arc::clone(opendal),
                    child_uri(table_location, &data_rel),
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
                uploaded_guard,
                ..
            } => {
                let (data_uri, file_len, rows_written, encode_report, footer_stats) = match writer {
                    CompactionPartWriter::Parquet(writer) => {
                        let (uri, summary, metadata) = writer.finish_remote()?;
                        uploaded_guard.push(uri.clone());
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
                        uploaded_guard.push(uri.clone());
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
}

impl<'a, 's> RollingPartWriter<'a, 's> {
    fn new(
        src: &'a IcebergTableSource,
        field_ids: &'a [i32],
        format: IcebergDataFormat,
        target_file_size_bytes: u64,
        sink: &'a mut PartOutputSink<'s>,
    ) -> Self {
        // A remote part is buffered whole in memory until its upload, so it always rolls at a
        // bounded size.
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
        }
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        if batch.num_rows == 0 {
            return Ok(());
        }
        if self.active.is_none() {
            let opened =
                self.sink
                    .open_writer(self.src, self.field_ids, self.format, self.file_seq)?;
            self.file_seq += 1;
            self.active = Some(opened);
        }
        let should_roll = {
            let (w, _) = self.active.as_mut().expect("active writer checked above");
            w.write_batch(batch)?;
            self.target_file_size_bytes > 0
                && w.estimated_bytes_written() >= self.target_file_size_bytes
        };
        if should_roll {
            let (w, rel) = self.active.take().expect("active writer checked above");
            self.finalize_part(w, rel)?;
        }
        Ok(())
    }

    fn finalize_part(
        &mut self,
        writer: CompactionPartWriter,
        rel: String,
    ) -> exn::Result<(), IoError> {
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
    task: &CompactionGroupTask,
    sink: &mut PartOutputSink<'_>,
    t0: Instant,
) -> exn::Result<CompactionGroupOutcome, IoError> {
    // Opening the source reloads metadata after the worker validates the output spec.
    reject_nested_fields(src.iceberg_fields())?;
    let schema = src.schema();
    let field_ids = src.field_ids();
    // Compacted files take the table's current `write.format.default`, whatever mix of
    // formats the inputs use.
    let format = src.write_data_format()?;
    let (morsels, _) = src.plan_morsels(None, &[], 65_536)?;
    let mut rolling =
        RollingPartWriter::new(src, &field_ids, format, task.target_file_size_bytes, sink);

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
        let mut all_batches = Vec::new();
        for morsel in &morsels {
            for batch in src.read_morsel(morsel, 8192)? {
                let compact = batch.compact();
                if compact.num_rows > 0 {
                    all_batches.push(compact);
                }
            }
        }
        if !all_batches.is_empty() {
            let combined = RowVector::concat(Arc::new(schema.clone()), &all_batches)
                .map_err(IoError::from_vector)?;
            if combined.num_rows > u32::MAX as usize {
                return Err(exn::Exn::new(IoError::overflow(
                    "Compaction sort group exceeds u32 row index capacity",
                )));
            }
            let sort_cols: Vec<goose_vector::FlatVector> = sort_indices
                .iter()
                .map(|&ci| combined.column(ci).to_flat())
                .collect();
            let mut order: Vec<u32> = (0..combined.num_rows as u32).collect();
            order.sort_by(|&a, &b| {
                let ai = a as usize;
                let bi = b as usize;
                for col in &sort_cols {
                    let cmp = compare_flat_at(col, ai, bi);
                    if cmp != std::cmp::Ordering::Equal {
                        return cmp;
                    }
                }
                a.cmp(&b)
            });
            let sorted = combined.take(&order);
            let mut off = 0usize;
            while off < sorted.num_rows {
                let chunk = (sorted.num_rows - off).min(8192);
                let slice = sorted.slice(off, chunk);
                rolling.write_batch(&slice)?;
                off += chunk;
            }
        }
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

#[inline]
fn compare_flat_at(col: &goose_vector::FlatVector, a: usize, b: usize) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    match (col.is_null(a), col.is_null(b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        (false, false) => {}
    }
    match col {
        goose_vector::FlatVector::Boolean { values, .. } => values.is_set(a).cmp(&values.is_set(b)),
        goose_vector::FlatVector::Int8 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::Int16 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::UInt8 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::UInt16 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::UInt32 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::UInt64 { values, .. } => values[a].cmp(&values[b]),
        goose_vector::FlatVector::Int32 { values, .. }
        | goose_vector::FlatVector::Date32 { values, .. } => {
            values.as_slice()[a].cmp(&values.as_slice()[b])
        }
        goose_vector::FlatVector::Int64 { values, .. }
        | goose_vector::FlatVector::TimestampMicros { values, .. } => {
            values.as_slice()[a].cmp(&values.as_slice()[b])
        }
        goose_vector::FlatVector::Decimal128 { values, .. } => {
            values.as_slice()[a].cmp(&values.as_slice()[b])
        }
        goose_vector::FlatVector::Float32 { values, .. } => {
            let s = values.as_slice();
            let fa = f32::from_bits(goose_ir::types::canonical_f32_bits(s[a]));
            let fb = f32::from_bits(goose_ir::types::canonical_f32_bits(s[b]));
            fa.total_cmp(&fb)
        }
        goose_vector::FlatVector::Float64 { values, .. } => {
            let s = values.as_slice();
            let fa = f64::from_bits(goose_ir::types::canonical_f64_bits(s[a]));
            let fb = f64::from_bits(goose_ir::types::canonical_f64_bits(s[b]));
            fa.total_cmp(&fb)
        }
        goose_vector::FlatVector::Utf8 { views, buffers, .. } => {
            let vs = views.as_slice();
            vs[a].as_bytes(buffers).cmp(vs[b].as_bytes(buffers))
        }
        goose_vector::FlatVector::Binary { views, buffers, .. } => {
            views[a].0.cmp_view(&views[b].0, buffers, buffers)
        }
        goose_vector::FlatVector::Variant { slices, arena, .. } => {
            let arena_s = arena.as_slice();
            slices[a]
                .as_variant(arena_s)
                .cmp(&slices[b].as_variant(arena_s))
        }
    }
}
