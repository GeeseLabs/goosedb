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

//! Lock-free per-driver streaming sink writer across Parquet, Goose, Iceberg, text, and custom
//! formats.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkWriteMode;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetMemory;
use crate::child_uri;
use crate::goose_db::GooseFragment;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::conform_batch;
use crate::iceberg::stored_type::transform_stored_value;
use crate::iceberg::writer::resolve_iceberg_write_layout_location;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::sink::DriverSinkOutcome;
use crate::sink::SinkConfig;
use crate::sink::StagedDataFile;
use crate::sink::hive;
use crate::sink::hive::format_hive_relative_path;
use crate::sink::hive::partition_columns;
use crate::sink::hive::scalar_to_partition_string;
use crate::sink::lock::STAGING_DIR_PREFIX;
use crate::sink::lock::delete_remote_objects;
use crate::sink::lock::ensure_directories;
use crate::sink::lock::new_run_id_for_host;
use crate::sink::lock::remote_single_file_staging_prefix;
use crate::sink::lock::validate_staging_dir_location;
use crate::sink::memory::GooseMemory;
use crate::sink::memory::IcebergLayoutKey;
use crate::sink::memory::shared_iceberg_write_layout_in;
use crate::sink::text::TextPartWriter;

enum PartWriterInner {
    Parquet {
        writer: Box<AdaptiveParquetWriter>,
        memory: Option<ParquetMemory>,
    },
    Text {
        writer: TextPartWriter,
        memory: Option<goose_vector::SinkMemoryReservation>,
    },
    GooseFile {
        writer: GooseFragment<File>,
        path: PathBuf,
        memory: Option<GooseMemory>,
    },
    GooseUpload {
        writer: GooseFragment<crate::opendal_store::upload::Upload>,
        memory: Option<GooseMemory>,
    },
    Custom(Box<dyn crate::FormatSinkWriter>),
}

struct ActivePartWriter {
    last_use: u64,
    writer: PartWriterInner,
    relative_path: String,
    partition_values: Vec<(String, Option<String>)>,
}

/// Per-table Apache Iceberg write state resolved once per sink run.
struct IcebergSinkState {
    field_ids: Vec<i32>,
    write_schema: Arc<IcebergSchema>,
    data_format: IcebergDataFormat,
    time_indices: Vec<usize>,
    /// Stored type of each Iceberg column, where it differs from the execution type.
    stored_types: Vec<Option<StoredType>>,
}

/// Lock-free per-morsel-driver streaming sink writer.
///
/// Each driver writes into its own unique shard sequence under `staging_dir`, supporting
/// automatic file rolling at `config.max_file_size_bytes` and Hive `PARTITION BY` subdirs
/// while preserving partition columns inside the Parquet files for full stats/pruning.
pub struct DriverSinkWriter {
    pub(crate) io_wait: Option<goose_vector::source::SinkIoWait>,
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    config: SinkConfig,
    schema: Schema,
    write_projection: Option<(Arc<Schema>, Vec<usize>)>,
    staged_layout: Option<crate::dataset_layout::AppendSchemaDecision>,
    custom_driver: Option<Arc<dyn crate::FormatDriver>>,
    single_file_target: bool,
    iceberg: Option<IcebergSinkState>,
    remote_store: Option<Arc<OpenDalObjectStore>>,
    remote_uploaded_uris: Vec<String>,
    memory_reservations: Option<goose_vector::SinkMemoryReservations>,
    cancelled: Option<Arc<AtomicBool>>,
    staging_dir: PathBuf,
    run_id: String,
    part_prefix: String,
    worker_id: usize,
    driver_id: usize,
    partitions: Vec<hive::PartitionColumn>,
    last_use: u64,
    file_seq: usize,
    active_writers: HashMap<Vec<Option<String>>, ActivePartWriter>,
    completed_files: Vec<StagedDataFile>,
    total_rows: u64,
    total_bytes: u64,
}

impl Drop for DriverSinkWriter {
    fn drop(&mut self) {
        if let Some(store) = &self.remote_store {
            let _ = delete_remote_objects(store, &self.remote_uploaded_uris, true);
        }
    }
}

impl DriverSinkWriter {
    pub fn new(
        config: SinkConfig,
        schema: Schema,
        staging_dir: impl AsRef<Path>,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::new_for_host(host, io, config, schema, staging_dir, worker_id, driver_id)
    }

    pub fn new_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        mut config: SinkConfig,
        schema: Schema,
        staging_dir: impl AsRef<Path>,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Self, IoError> {
        let target_loc = config.target_location();
        config.check_target_write(&target_loc)?;
        let lh = crate::LakehouseGlobalContext::of(&host);
        let custom_driver = config.resolve_custom_driver_in(&lh)?;
        if config.format == SinkFormat::Memory && custom_driver.is_none() {
            exn::bail!(IoError::invalid_sql("Memory sink requires a session"));
        }
        if custom_driver.is_none() {
            config.validate_write_options(&schema)?;
        }
        let single_file_target = custom_driver.as_ref().map_or_else(
            || config.is_single_file_target_in(&lh),
            |driver| driver.is_single_file_sink_target(&target_loc),
        );
        let mut write_projection = None;
        if custom_driver.is_none()
            && !single_file_target
            && let Some(decision) =
                crate::sink::dataset::resolve_dataset_existing_layout(&config, &schema)?
        {
            if config.partition_by.is_empty() && !decision.effective_partition_by.is_empty() {
                config.partition_by = decision.effective_partition_by.clone();
            }
            if decision.strip_partition_columns_in_file {
                let part_set: std::collections::BTreeSet<String> = decision
                    .effective_partition_by
                    .iter()
                    .map(|name| name.to_ascii_lowercase())
                    .collect();
                let keep_indices: Vec<usize> = schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, field)| {
                        (!part_set.contains(&field.name.to_ascii_lowercase())).then_some(idx)
                    })
                    .collect();
                if !keep_indices.is_empty() && keep_indices.len() < schema.len() {
                    let proj_schema =
                        Arc::new(crate::dataset_layout::project_non_partition_schema(
                            &schema,
                            &decision.effective_partition_by,
                        ));
                    write_projection = Some((proj_schema, keep_indices));
                }
            }
        }
        let staged_layout = (custom_driver.is_none()
            && !single_file_target
            && config.write_mode == SinkWriteMode::Append
            && matches!(
                config.format,
                SinkFormat::Parquet | SinkFormat::Csv | SinkFormat::Jsonl
            ))
        .then(|| crate::dataset_layout::AppendSchemaDecision {
            effective_partition_by: config.partition_by.clone(),
            strip_partition_columns_in_file: write_projection.is_some(),
        });
        let partitions = partition_columns(&config, &schema)?;
        if single_file_target && config.write_mode == SinkWriteMode::Append {
            let ext = custom_driver.as_ref().map_or_else(
                || config.part_file_extension(),
                |driver| driver.sink_file_extension(),
            );
            let suffix = if config.format == SinkFormat::Parquet {
                "; use a directory target or Iceberg format"
            } else {
                "; use a directory target"
            };
            exn::bail!(IoError::data_corruption(format!(
                "Cannot APPEND to a single .{ext} file{suffix}"
            )));
        }
        if single_file_target && !config.partition_by.is_empty() {
            let ext = custom_driver.as_ref().map_or_else(
                || config.part_file_extension(),
                |driver| driver.sink_file_extension(),
            );
            exn::bail!(IoError::data_corruption(format!(
                "Cannot use PARTITION BY with a single .{ext} file target; use a directory path"
            )));
        }

        // Keep one run for catalog publication and rollback. Flatten the worker's
        // attempt directory into each file name so partition paths stay unchanged.
        let mut staging_dir = staging_dir.as_ref().to_path_buf();
        let attempt = staging_dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(&format!("w{worker_id}-a")))
            .and_then(|id| id.parse::<u64>().ok());
        if attempt.is_some() {
            staging_dir.pop();
        }
        validate_staging_dir_location(&target_loc, &staging_dir)?;
        let shared_run_id = staging_dir
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix(STAGING_DIR_PREFIX))
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        let run_id = shared_run_id
            .clone()
            .unwrap_or_else(|| new_run_id_for_host(&host));
        let part_prefix = match attempt {
            Some(id) => format!("part-{run_id}-w{worker_id}-a{id}"),
            None => format!("part-{run_id}-w{worker_id}"),
        };
        let write_loc = config.write_location(&run_id);
        if write_loc != target_loc {
            config.check_target_write(&write_loc)?;
        }

        let remote_store = if is_remote_uri(&target_loc) {
            Some(Arc::new(OpenDalObjectStore::from_uri_for_host(
                Arc::clone(&host),
                &target_loc,
                config.credentials.clone(),
            )?))
        } else {
            None
        };

        let iceberg = if config.format == SinkFormat::Iceberg {
            let requested = config.requested_iceberg_data_format()?;
            let key = shared_run_id.map(|run_id| IcebergLayoutKey {
                run_id,
                target: target_loc.clone(),
                write_mode: config.write_mode,
                requested,
                base_spec: config.iceberg_base_spec.clone(),
                temporal_columns: config.iceberg_temporal_columns.clone(),
                schema: schema.clone(),
            });
            let (write_schema, data_format) = shared_iceberg_write_layout_in(&lh, key, || {
                let (ice_schema, format) = resolve_iceberg_write_layout_location(
                    &target_loc,
                    &schema,
                    config.write_mode,
                    &config.credentials,
                    requested,
                    &config.iceberg_write_options(),
                )?;
                Ok((Arc::new(ice_schema), format))
            })?;
            if data_format == IcebergDataFormat::Goose {
                config.goose_write_options().validate_for_schema(&schema)?;
            }
            let field_ids = write_schema.fields.iter().map(|field| field.id).collect();
            let time_indices = write_schema
                .fields
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| (field.ty.as_primitive() == Some("time")).then_some(idx))
                .collect();
            let stored_types = write_schema
                .fields
                .iter()
                .map(|field| field.stored_type())
                .collect();
            Some(IcebergSinkState {
                field_ids,
                write_schema,
                data_format,
                time_indices,
                stored_types,
            })
        } else {
            None
        };

        Ok(Self {
            host,
            io,
            config,
            schema,
            write_projection,
            staged_layout,
            custom_driver,
            single_file_target,
            iceberg,
            remote_store,
            remote_uploaded_uris: Vec::new(),
            io_wait: None,
            memory_reservations: None,
            cancelled: None,
            staging_dir,
            run_id,
            part_prefix,
            worker_id,
            driver_id,
            partitions,
            last_use: 0,
            file_seq: 0,
            active_writers: HashMap::new(),
            completed_files: Vec::new(),
            total_rows: 0,
            total_bytes: 0,
        })
    }

    pub(crate) fn set_memory_reservations(
        &mut self,
        reservations: goose_vector::SinkMemoryReservations,
    ) {
        self.memory_reservations = Some(reservations);
    }

    pub(crate) fn set_cancelled(&mut self, cancelled: Option<Arc<AtomicBool>>) {
        self.cancelled = cancelled;
    }

    fn check_cancelled(&self) -> exn::Result<(), IoError> {
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Query deadline expired"));
        }
        if self
            .cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Sink writer cancelled"));
        }
        Ok(())
    }

    /// Streams a `RowVector` (compacted or with an active selection vector) into staged file(s).
    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        self.check_cancelled()?;
        let mut compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }
        if let Some(widened) = widen_narrow_decimals(&self.schema, &compact)? {
            compact = widened;
        }

        if let Some(ice) = &self.iceberg {
            compact = conform_batch(&ice.write_schema.fields, &ice.stored_types, compact)?;
            for &idx in &ice.time_indices {
                let column = compact.column(idx);
                for row in 0..compact.num_rows {
                    if let goose_ir::ScalarValue::Int64(us) = column.get_scalar(row)
                        && !(0..crate::iceberg::partition::MICROS_PER_DAY).contains(&us)
                    {
                        exn::bail!(IoError::invalid_sql(
                            "Iceberg TIME must be microseconds within one day"
                        ));
                    }
                }
            }
        }
        if self.partitions.is_empty() {
            self.write_to_partition(Vec::new(), &compact)?;
            return Ok(());
        }

        // Avoid a take for a single partition and compute each row's transforms only once.
        let first_key = self.extract_partition_key(&compact, 0)?;
        let mut groups: BTreeMap<Vec<Option<String>>, Vec<u32>> = BTreeMap::new();
        for row in 1..compact.num_rows {
            let key = self.extract_partition_key(&compact, row)?;
            if groups.is_empty() {
                if key == first_key {
                    continue;
                }
                groups.insert(first_key.clone(), (0..row as u32).collect());
            }
            groups.entry(key).or_default().push(row as u32);
        }
        if groups.is_empty() {
            return self.write_to_partition(first_key, &compact);
        }

        for (key, indices) in groups {
            let sub = compact.take(&indices);
            self.write_to_partition(key, &sub)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<goose_vector::SinkEncodeTask>, IoError> {
        if self.memory_reservations.is_some()
            || self.custom_driver.is_some()
            || !self.config.is_single_parquet_file()
        {
            self.write_batch(batch)?;
            return Ok(None);
        }
        let key = Vec::new();
        if !self.active_writers.contains_key(&key) {
            let part = self.open_part_writer(&key)?;
            self.active_writers.insert(key.clone(), part);
        }
        let PartWriterInner::Parquet { writer, .. } = &mut self
            .active_writers
            .get_mut(&key)
            .expect("single-file writer initialized")
            .writer
        else {
            unreachable!("single Parquet target uses a Parquet writer");
        };
        let widened = widen_narrow_decimals(&self.schema, batch)?;
        let write_batch = widened.as_ref().unwrap_or(batch);
        writer.prepare_shared_batch_with_wait(write_batch, self.io_wait)
    }

    fn extract_partition_key(
        &self,
        batch: &RowVector,
        row: usize,
    ) -> exn::Result<Vec<Option<String>>, IoError> {
        let stored_types = self
            .iceberg
            .as_ref()
            .map(|ice| ice.stored_types.as_slice())
            .unwrap_or_default();
        self.partitions
            .iter()
            .map(|column| {
                let sv = batch.column(column.source).get_scalar(row);
                let stored = stored_types.get(column.source).copied().flatten();
                let value = transform_stored_value(stored, column.transform, sv)?;
                Ok(scalar_to_partition_string(&value))
            })
            .collect()
    }

    fn write_to_partition(
        &mut self,
        key: Vec<Option<String>>,
        batch: &RowVector,
    ) -> exn::Result<(), IoError> {
        let allow_roll = !self.single_file_target && self.config.max_file_size_bytes > 0;

        let input = batch;
        let mut offset = 0;
        while offset < input.num_rows {
            let tail;
            let batch = if offset == 0 {
                input
            } else {
                tail = input.slice(offset, input.num_rows - offset);
                &tail
            };
            // The part leaves the map while it writes so that memory pressure can close the
            // other open parts.
            let mut active = match self.active_writers.remove(&key) {
                Some(active) => active,
                None => self.open_part_writer(&key)?,
            };
            let (consumed, est_bytes, footer_pressure) = self.write_part(&mut active, batch)?;
            let should_roll = consumed < batch.num_rows
                || (!self.single_file_target && footer_pressure)
                || (allow_roll && est_bytes >= self.config.max_file_size_bytes);

            if should_roll {
                self.close_active_writer(active)?;
            } else {
                self.last_use += 1;
                active.last_use = self.last_use;
                self.active_writers.insert(key.clone(), active);
            }
            if consumed == batch.num_rows {
                return Ok(());
            }
            offset += consumed;
        }
        Ok(())
    }

    /// Writes rows from the front of `batch` into `active` and returns the rows written, the
    /// part's estimated size, and whether its retained memory asks for a roll.
    fn write_part(
        &mut self,
        active: &mut ActivePartWriter,
        batch: &RowVector,
    ) -> exn::Result<(usize, u64, bool), IoError> {
        let allow_roll = !self.single_file_target;
        let projected = if let Some((ref proj_schema, ref keep_indices)) = self.write_projection {
            let cols = keep_indices
                .iter()
                .map(|&idx| batch.column(idx).clone())
                .collect();
            Some(
                RowVector::new_with_rows(Arc::clone(proj_schema), cols, batch.num_rows)
                    .map_err(IoError::from_vector)?,
            )
        } else {
            None
        };
        let mut relieve = || self.relieve_memory_pressure();
        let mut consumed = batch.num_rows;
        let (est_bytes, footer_pressure) = match &mut active.writer {
            PartWriterInner::Parquet { writer, memory } => {
                let write_batch = projected.as_ref().unwrap_or(batch);
                let pressure = if let Some(memory) = memory {
                    consumed = memory.write(writer, write_batch, allow_roll, &mut relieve)?;
                    memory.should_roll(writer)
                } else {
                    writer.write_batch(write_batch)?;
                    false
                };
                (writer.estimated_bytes_written(), pressure)
            }
            PartWriterInner::GooseFile { writer, memory, .. } => {
                let pressure = if let Some(memory) = memory {
                    consumed = memory.write(writer, batch, allow_roll, &mut relieve)?;
                    memory.should_roll(writer)
                } else {
                    writer.write_batch(batch)?;
                    false
                };
                (writer.estimated_bytes_written(), pressure)
            }
            PartWriterInner::GooseUpload { writer, memory } => {
                let pressure = if let Some(memory) = memory {
                    consumed = memory.write(writer, batch, allow_roll, &mut relieve)?;
                    memory.should_roll(writer)
                } else {
                    writer.write_batch(batch)?;
                    false
                };
                (writer.estimated_bytes_written(), pressure)
            }
            PartWriterInner::Text { writer, memory } => {
                let write_batch = projected.as_ref().unwrap_or(batch);
                if let Some(resize) = memory {
                    writer.write_reserved(write_batch, resize, &mut relieve)?;
                } else {
                    writer.write_batch(write_batch)?;
                }
                (writer.estimated_bytes_written(), false)
            }
            PartWriterInner::Custom(writer) => {
                writer.write_batch(batch)?;
                (writer.estimated_bytes_written(), false)
            }
        };
        Ok((consumed, est_bytes, footer_pressure))
    }

    /// The currently written part is outside the map and cannot evict itself.
    fn relieve_memory_pressure(&mut self) -> exn::Result<bool, IoError> {
        let Some(key) = self
            .active_writers
            .iter()
            .min_by_key(|(_, part)| part.last_use)
            .map(|(key, _)| key.clone())
        else {
            return Ok(false);
        };
        let part = self.active_writers.remove(&key).expect("open part");
        self.close_active_writer(part)?;
        Ok(true)
    }

    fn with_eviction<T>(
        &mut self,
        mut reserve: impl FnMut(&goose_vector::SinkMemoryReservations) -> exn::Result<T, IoError>,
    ) -> exn::Result<Option<T>, IoError> {
        while let Some(make) = &self.memory_reservations {
            match reserve(make) {
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded
                        && self.relieve_memory_pressure()? =>
                {
                    continue;
                }
                result => return result.map(Some),
            }
        }
        Ok(None)
    }

    fn open_part_writer(
        &mut self,
        key: &[Option<String>],
    ) -> exn::Result<ActivePartWriter, IoError> {
        // Bound file descriptors even when the query has no memory limit.
        const MAX_OPEN_PARTS: usize = 32;
        let max_parts = match (&self.remote_store, &self.memory_reservations) {
            (Some(_), Some(make)) => (make.target_work_bytes
                / crate::opendal_store::upload::UPLOAD_BYTES)
                .clamp(1, MAX_OPEN_PARTS),
            _ => MAX_OPEN_PARTS,
        };
        if self.active_writers.len() >= max_parts {
            self.relieve_memory_pressure()?;
        }
        let seq = self.file_seq;
        self.file_seq += 1;

        let ext = match &self.custom_driver {
            Some(driver) => driver.sink_file_extension(),
            None => match &self.iceberg {
                Some(ice) => ice.data_format.extension(),
                None => self.config.part_file_extension(),
            },
        };
        let filename = format!("{}-d{}-{seq:05}.{ext}", self.part_prefix, self.driver_id);
        let (relative_path, partition_values) = format_hive_relative_path(
            &self.partitions,
            key,
            filename,
            self.config.format == SinkFormat::Iceberg,
        );

        let schema = self.schema.clone();
        let is_goose =
            self.config.format == SinkFormat::Goose || self.iceberg_goose_field_ids().is_some();
        let writer = if let Some(driver) = &self.custom_driver {
            let path = if self.remote_store.is_some() {
                None
            } else {
                Some(self.prepare_local_part(Path::new(&relative_path))?)
            };
            let destination = path.as_deref().map_or(
                crate::FormatSinkDestination::Remote,
                crate::FormatSinkDestination::Local,
            );
            PartWriterInner::Custom(driver.create_sink_writer(
                &self.config,
                &self.schema,
                destination,
            )?)
        } else if is_goose {
            let memory = self.with_eviction(|make| GooseMemory::new(make, &schema))?;
            if self.remote_store.is_some() {
                let upload = self.open_upload(&relative_path)?;
                let options = self.config.goose_write_options();
                let writer = match self.iceberg_goose_field_ids() {
                    Some(ids) => GooseFragment::new_with_field_ids_in(
                        &self.io,
                        upload,
                        &self.schema,
                        &options,
                        ids,
                    )?,
                    None => GooseFragment::new_in(&self.io, upload, &self.schema, &options)?,
                };
                PartWriterInner::GooseUpload { writer, memory }
            } else {
                let staged_path = self.prepare_local_part(Path::new(&relative_path))?;
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&staged_path)
                    .map_err(|e| {
                        IoError::transport(format!("Cannot create Goose fragment: {e}"))
                    })?;
                let options = self.config.goose_write_options();
                let writer = match self.iceberg_goose_field_ids() {
                    Some(ids) => GooseFragment::new_with_field_ids_in(
                        &self.io,
                        file,
                        &self.schema,
                        &options,
                        ids,
                    )?,
                    None => GooseFragment::new_in(&self.io, file, &self.schema, &options)?,
                };
                PartWriterInner::GooseFile {
                    writer,
                    path: staged_path,
                    memory,
                }
            }
        } else if self.config.is_text_format() {
            let compression = self.config.text_file_compression().unwrap_or_default();
            let schema = self.part_schema();
            let memory = self.with_eviction(|make| {
                let mut resize = (make.create)();
                resize(TextPartWriter::initial_bytes(&schema, compression))?;
                Ok(resize)
            })?;
            let writer = if self.remote_store.is_some() {
                let upload = self.open_upload(&relative_path)?;
                TextPartWriter::new_remote(upload, &schema, &self.config)?
            } else {
                let staged_path = self.prepare_local_part(Path::new(&relative_path))?;
                TextPartWriter::new_file(&staged_path, &schema, &self.config)?
            };
            PartWriterInner::Text { writer, memory }
        } else {
            let write_schema = self.part_schema();
            let memory = self.with_eviction(|make| ParquetMemory::new(make, &write_schema))?;
            let mut parquet = if self.remote_store.is_some() {
                let upload = self.open_upload(&relative_path)?;
                AdaptiveParquetWriter::new_remote(
                    upload,
                    &write_schema,
                    self.config.encoder.clone(),
                    self.iceberg.as_ref().map(|ice| ice.field_ids.as_slice()),
                )?
            } else {
                let staged_path = self.prepare_local_part(Path::new(&relative_path))?;
                AdaptiveParquetWriter::new_with_field_ids(
                    &staged_path,
                    &write_schema,
                    self.config.encoder.clone(),
                    self.iceberg.as_ref().map(|ice| ice.field_ids.as_slice()),
                )?
            };
            let sort_fields: Vec<_> = self.config.sort_order.iter().map(|s| s.0.clone()).collect();
            parquet.set_sort_order(&sort_fields);
            if self.config.format == SinkFormat::Parquet {
                parquet.set_partition_columns(&self.config.partition_by);
            }
            if let Some(ice) = &self.iceberg {
                parquet.transform_arrow_schema(|plan, schema| {
                    crate::iceberg::nested_parquet::apply_iceberg_types_to_arrow_schema(
                        plan,
                        schema,
                        &ice.write_schema.fields,
                    )
                })?;
            }
            PartWriterInner::Parquet {
                writer: Box::new(parquet),
                memory,
            }
        };
        Ok(ActivePartWriter {
            last_use: 0,
            writer,
            relative_path,
            partition_values,
        })
    }

    /// The columns a part file stores, without partition columns that only its path states.
    fn part_schema(&self) -> Schema {
        self.write_projection
            .as_ref()
            .map_or_else(|| self.schema.clone(), |(proj, _)| (**proj).clone())
    }

    /// Iceberg field IDs to embed when this writer stages `.goose` Iceberg data files.
    fn iceberg_goose_field_ids(&self) -> Option<&[i32]> {
        self.iceberg
            .as_ref()
            .filter(|ice| ice.data_format == IcebergDataFormat::Goose)
            .map(|ice| ice.field_ids.as_slice())
    }

    fn prepare_local_part(&self, relative: &Path) -> exn::Result<PathBuf, IoError> {
        if let Some(parent) = self
            .staging_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                IoError::internal(format!("Failed to create {}: {e}", parent.display()))
            })?;
        }
        ensure_directories(
            &self.staging_dir,
            relative.parent().unwrap_or(Path::new("")),
        )?;
        Ok(self.staging_dir.join(relative))
    }

    fn upload_destination(&self, relative_path: &str) -> exn::Result<(String, bool), IoError> {
        let target = crate::canonicalize_remote_uri(&self.config.write_location(&self.run_id))?;
        let trimmed = target.trim_end_matches('/');
        let uri = if self.single_file_target {
            format!(
                "{}{relative_path}",
                remote_single_file_staging_prefix(trimmed, &self.run_id)?
            )
        } else if self.config.format == SinkFormat::Iceberg {
            child_uri(
                trimmed,
                &format!("data/staged-{}/{relative_path}", self.run_id),
            )
        } else {
            child_uri(trimmed, relative_path)
        };
        self.config
            .credentials
            .location_policy()
            .check_write_path(&uri)?;
        self.check_cancelled()?;
        let exclusive = self.custom_driver.is_some()
            || self.single_file_target
            || (self.config.format != SinkFormat::Iceberg
                && self.config.write_mode == SinkWriteMode::Append);
        Ok((uri, exclusive))
    }

    fn open_upload(
        &mut self,
        relative_path: &str,
    ) -> exn::Result<crate::opendal_store::upload::Upload, IoError> {
        let (uri, exclusive) = self.upload_destination(relative_path)?;
        let reservation = self.with_eviction(crate::opendal_store::upload::reserve_upload)?;
        crate::opendal_store::upload::ObjectWriter::open(
            self.remote_store.clone().expect("remote part"),
            uri,
            exclusive,
            self.cancelled.clone(),
            self.io_wait,
            reservation,
        )
    }

    fn upload_part(&mut self, relative_path: &str, data: Vec<u8>) -> exn::Result<String, IoError> {
        let (uri, exclusive) = self.upload_destination(relative_path)?;
        let store = self.remote_store.as_ref().expect("remote part");
        let st = Arc::clone(store);
        let uri_c = uri.clone();
        if exclusive {
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                st.write_if_not_exists(&uri_c, data).await
            })?;
        } else {
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                st.write_all(&uri_c, data).await
            })?;
        }
        self.remote_uploaded_uris.push(uri.clone());
        Ok(uri)
    }

    fn close_custom_part(
        &mut self,
        writer: Box<dyn crate::FormatSinkWriter>,
        relative_path: String,
        partition_values: Vec<(String, Option<String>)>,
    ) -> exn::Result<(), IoError> {
        let part = writer.finish()?;
        let staged_path = self.staging_dir.join(&relative_path);
        let (bytes_written, remote_uri) = match (&self.remote_store, part.remote_data) {
            (Some(_), Some(data)) => {
                let len = data.len() as u64;
                (len, Some(self.upload_part(&relative_path, data)?))
            }
            (None, None) => (part.bytes_written, None),
            _ => exn::bail!(IoError::internal(
                "Custom sink produced a part for the wrong destination"
            )),
        };
        self.total_rows += part.rows_written;
        self.total_bytes += bytes_written;
        self.completed_files.push(StagedDataFile {
            staged_path,
            relative_path,
            partition_values,
            rows_written: part.rows_written,
            bytes_written,
            encode_report: None,
            remote_uri,
            iceberg_footer_stats: None,
            custom_meta_json: part.custom_meta_json,
        });
        Ok(())
    }

    fn close_active_writer(&mut self, active: ActivePartWriter) -> exn::Result<(), IoError> {
        self.check_cancelled()?;
        if let PartWriterInner::Custom(w) = active.writer {
            return self.close_custom_part(w, active.relative_path, active.partition_values);
        }
        let (
            rows_written,
            bytes_written,
            encode_report,
            logical_staged_path,
            remote_uri,
            iceberg_footer_stats,
        ) = if self.remote_store.is_some() {
            let (uri, data_len, rows_written, encode_report, stats) = match active.writer {
                PartWriterInner::Parquet { writer, .. } => {
                    let (uri, summary, metadata) = writer.finish_remote()?;
                    self.remote_uploaded_uris.push(uri.clone());
                    let ice_stats = match &self.iceberg {
                        Some(ice) => Some(
                            crate::iceberg::writer::compute_parquet_footer_stats_from_metadata(
                                &metadata,
                                &self.schema,
                                &ice.write_schema,
                            )?,
                        ),
                        None => None,
                    };
                    (
                        uri,
                        summary.bytes_written,
                        summary.rows_written,
                        Some(summary.encode_report),
                        ice_stats,
                    )
                }
                PartWriterInner::Text { writer, .. } => {
                    let (uri, rows, bytes) = writer.finish_remote()?;
                    self.remote_uploaded_uris.push(uri.clone());
                    (uri, bytes, rows, None, None)
                }
                PartWriterInner::GooseUpload { writer, .. } => {
                    let (mut upload, rows, bytes, columns) = writer.finish_with_columns()?;
                    // Iceberg statistics come from the catalog summary just written, so the
                    // coordinator commits this file without reading it back.
                    let ice_stats = match &self.iceberg {
                        Some(ice) => Some(crate::iceberg::writer::goose_file_stats(
                            rows,
                            &self.schema,
                            &columns,
                            &self.schema,
                            &ice.write_schema,
                        )?),
                        None => None,
                    };
                    let uri = crate::opendal_store::upload::ObjectWriter::complete(&mut upload)?;
                    self.remote_uploaded_uris.push(uri.clone());
                    (uri, bytes, rows, None, ice_stats)
                }
                PartWriterInner::Custom(_) => unreachable!("already closed custom part"),
                PartWriterInner::GooseFile { .. } => {
                    exn::bail!(IoError::internal("Expected a remote Goose fragment"));
                }
            };

            (
                rows_written,
                data_len,
                encode_report,
                self.staging_dir.join(Path::new(&active.relative_path)),
                Some(uri),
                stats,
            )
        } else {
            match active.writer {
                PartWriterInner::Parquet { writer, .. } => {
                    let summary = writer.finish()?;
                    let staged_path = summary.path.clone();
                    let bytes = summary.bytes_written;
                    (
                        summary.rows_written,
                        bytes,
                        Some(summary.encode_report),
                        staged_path,
                        None,
                        None,
                    )
                }
                PartWriterInner::Text { writer, .. } => {
                    let (staged_path, rows, bytes) = writer.finish_file()?;
                    (rows, bytes, None, staged_path, None, None)
                }
                PartWriterInner::GooseFile { writer, path, .. } => {
                    let (_, rows, bytes) = writer.finish()?;
                    (rows, bytes, None, path, None, None)
                }
                PartWriterInner::Custom(_) => unreachable!("already closed custom part"),
                PartWriterInner::GooseUpload { .. } => {
                    exn::bail!(IoError::internal("Expected a local Goose fragment"));
                }
            }
        };
        self.total_rows += rows_written;
        self.total_bytes += bytes_written;
        self.completed_files.push(StagedDataFile {
            staged_path: logical_staged_path,
            relative_path: active.relative_path,
            partition_values: active.partition_values,
            rows_written,
            bytes_written,
            encode_report,
            remote_uri,
            iceberg_footer_stats,
            custom_meta_json: None,
        });
        Ok(())
    }

    /// Finalizes all open partition writers and returns this driver's staged outcome.
    /// If 0 rows were written to this driver, returns 0 staged files.
    pub fn finish(mut self) -> exn::Result<DriverSinkOutcome, IoError> {
        self.check_cancelled()?;
        let mut keys: Vec<Vec<Option<String>>> = self.active_writers.keys().cloned().collect();
        keys.sort();
        for key in keys {
            if let Some(active) = self.active_writers.remove(&key) {
                self.close_active_writer(active)?;
            }
        }
        self.check_cancelled()?;
        // Ownership of remote staged objects transfers to the coordinator commit / abort handler.
        self.remote_uploaded_uris.clear();
        let encode_reports = self
            .completed_files
            .iter()
            .filter_map(|f| f.encode_report.clone())
            .collect();

        Ok(DriverSinkOutcome {
            worker_id: self.worker_id,
            driver_id: self.driver_id,
            staging_dir: self.staging_dir.clone(),
            staged_files: std::mem::take(&mut self.completed_files),
            rows_written: self.total_rows,
            bytes_written: self.total_bytes,
            encode_reports,
            staged_layout: self.staged_layout.clone(),
        })
    }
}

/// Restores narrow `Decimal(p <= 18, s)` columns stored physically as `Int64` to `Decimal128`
/// before any partition formatting, Iceberg conformation, or sink encoding runs.
fn widen_narrow_decimals(
    schema: &Schema,
    batch: &RowVector,
) -> exn::Result<Option<RowVector>, IoError> {
    let needs_widen = schema.fields().iter().zip(&batch.columns).any(|(f, col)| {
        f.data_type.narrow_decimal_spec().is_some() && col.data_type() == goose_ir::DataType::Int64
    });
    if !needs_widen {
        return Ok(None);
    }
    let cols = batch
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            schema
                .fields()
                .get(i)
                .and_then(|field| col.widen_narrow_decimal(&field.data_type))
                .unwrap_or_else(|| col.clone())
        })
        .collect();
    let mut widened = RowVector::new_with_rows(Arc::clone(&batch.schema), cols, batch.num_rows)
        .map_err(IoError::from_vector)?;
    widened.selection = batch.selection.clone();
    Ok(Some(widened))
}
