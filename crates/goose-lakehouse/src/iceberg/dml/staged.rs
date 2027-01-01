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

//! Staged data file ingestion for atomic Iceberg `UPDATE` and `MERGE` DML commits.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WriteOriginWire;
use goose_vector::RowVector;
use goose_vector::SinkMemoryReservations;

use crate::IoError;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetMemory;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::PartitionSpecExt;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::transform_stored_value;
use crate::iceberg::writer::IcebergStagedFile;
use crate::iceberg::writer::compute_data_file_stats;
use crate::iceberg::writer::move_file;
use crate::iceberg::writer::validate_precomputed_footer_stats;
use crate::iceberg::writer::validate_staged_partition_map;
use crate::local_io::AdmittedFile;
use crate::sink::validate_relative_file;

/// Immutable Iceberg table schema, active snapshot ID, and default partition spec captured for
/// staging `UPDATE`/`MERGE` Parquet data files.
#[derive(Debug, Clone)]
pub struct DmlStagingMetadata {
    schema: Schema,
    schema_id: i32,
    field_ids: Vec<i32>,
    ice_fields: Vec<IcebergField>,
    format_version: i32,
    spec_id: i32,
    current_snapshot_id: Option<i64>,
    partition_spec: Option<PartitionSpec>,
}

fn check_dml_location_write_policy(
    location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if crate::is_remote_uri(location) {
        let canonical = crate::canonicalize_remote_uri(location)?;
        credentials.location_policy().check_write_path(&canonical)?;
    } else {
        let local = crate::opendal_store::local_path_from_location(location)?;
        credentials
            .location_policy()
            .check_concrete_read_path(&local.to_string_lossy())?;
        credentials
            .location_policy()
            .check_write_path(&local.join("metadata").to_string_lossy())?;
    }
    Ok(())
}

impl DmlStagingMetadata {
    /// Constructs staging metadata from loaded [`IcebergTableMetadata`].
    pub fn from_metadata(meta: &IcebergTableMetadata) -> exn::Result<Self, IoError> {
        let ice_schema = meta.current_schema()?;
        let (schema, _) = iceberg_schema_to_ir(ice_schema)?;
        let field_ids = ice_schema.fields.iter().map(|f| f.id).collect();
        let partition_spec = meta
            .partition_specs
            .iter()
            .find(|s| s.spec_id == meta.default_spec_id)
            .cloned();
        Ok(Self {
            schema,
            schema_id: meta.current_schema_id,
            field_ids,
            ice_fields: ice_schema.fields.clone(),
            format_version: meta.format_version,
            spec_id: meta.default_spec_id,
            current_snapshot_id: meta.current_snapshot_id,
            partition_spec,
        })
    }

    /// Constructs staging metadata directly from an already-opened
    /// [`crate::iceberg::IcebergTableSource`] without issuing a second metadata/catalog read
    /// (eliminating TOCTOU drift between scan snapshot open and staging metadata construction),
    /// while enforcing location write policy and table write ownership.
    pub fn from_table_source(
        source: &crate::iceberg::IcebergTableSource,
        location: &str,
        credentials: &StorageCredentials,
        write_origin: &WriteOriginWire,
    ) -> exn::Result<Self, IoError> {
        check_dml_location_write_policy(location, credentials)?;
        crate::iceberg::ownership::check_table_write(
            location,
            source.table_properties(),
            write_origin,
        )?;
        let spec_id = source.default_spec_id();
        let field_ids = source.ice_fields.iter().map(|f| f.id).collect();
        let partition_spec = source.partition_specs.get(&spec_id).cloned();
        Ok(Self {
            schema: source.schema.clone(),
            schema_id: source.current_schema_id(),
            field_ids,
            ice_fields: source.ice_fields.clone(),
            format_version: source.format_version(),
            spec_id,
            current_snapshot_id: source.current_snapshot_id(),
            partition_spec,
        })
    }

    /// Loads staging metadata from a local or remote Iceberg table location while enforcing
    /// [`StorageCredentials`] location policy (read and write) and table write ownership.
    pub fn load_location(
        location: &str,
        credentials: &StorageCredentials,
        write_origin: &WriteOriginWire,
    ) -> exn::Result<Self, IoError> {
        check_dml_location_write_policy(location, credentials)?;
        let backend = if crate::is_remote_uri(location) {
            let canonical = crate::canonicalize_remote_uri(location)?;
            CompactBackend::from_location(&canonical, credentials)?
        } else {
            CompactBackend::from_location(location, credentials)?
        };
        let loaded = backend.load_for_write("No Iceberg table found", write_origin)?;
        Self::from_metadata(&loaded.metadata)
    }

    /// Loads staging metadata from a catalog-managed Iceberg table while enforcing location
    /// policy and table write ownership.
    pub fn load_catalog(
        location: &str,
        target: impl Into<CatalogTableTarget>,
        credentials: &StorageCredentials,
        write_origin: &WriteOriginWire,
    ) -> exn::Result<Self, IoError> {
        check_dml_location_write_policy(location, credentials)?;
        let backend = CompactBackend::from_catalog(location, target.into(), credentials)?;
        let loaded = backend.load_for_write("No Iceberg table found", write_origin)?;
        Self::from_metadata(&loaded.metadata)
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn schema_id(&self) -> i32 {
        self.schema_id
    }

    pub fn spec_id(&self) -> i32 {
        self.spec_id
    }

    pub fn format_version(&self) -> i32 {
        self.format_version
    }

    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }
}

/// Ownership handle for a temporary DML staging directory, cleaning up automatically on drop.
#[derive(Debug)]
enum StagingDirOwner {
    Local(PathBuf),
    Temp(tempfile::TempDir),
}

impl StagingDirOwner {
    fn path(&self) -> &Path {
        match self {
            Self::Local(dir) => dir,
            Self::Temp(temp) => temp.path(),
        }
    }
}

impl Drop for StagingDirOwner {
    fn drop(&mut self) {
        if let Self::Local(dir) = self {
            crate::sink::cleanup_staging_dir(dir);
        }
    }
}

/// RAII container owning temporary staged DML Parquet files and cleaning up their staging
/// directory on drop.
#[derive(Debug)]
pub struct StagedDmlFiles {
    staging_dir: Option<StagingDirOwner>,
    files: Vec<IcebergStagedFile>,
}

impl StagedDmlFiles {
    pub fn files(&self) -> &[IcebergStagedFile] {
        &self.files
    }

    pub fn into_files_with_guard(mut self) -> (Vec<IcebergStagedFile>, StagedDmlGuard) {
        let files = std::mem::take(&mut self.files);
        let guard = StagedDmlGuard {
            _staging_dir: self.staging_dir.take(),
        };
        (files, guard)
    }
}

/// RAII cleanup guard for a DML staging directory after files are handed to
/// [`crate::iceberg::IcebergDmlRequest`].
#[derive(Debug)]
pub struct StagedDmlGuard {
    _staging_dir: Option<StagingDirOwner>,
}

fn append_partition_key_bytes(out: &mut Vec<u8>, value: Option<&ScalarValue>) {
    match value {
        None | Some(ScalarValue::Null(_)) => out.push(0),
        Some(ScalarValue::Boolean(b)) => out.extend_from_slice(&[1, u8::from(*b)]),
        Some(ScalarValue::Int8(v)) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Int16(v)) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Int32(v)) => {
            out.push(4);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Int64(v)) => {
            out.push(5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::UInt8(v)) => {
            out.push(6);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::UInt16(v)) => {
            out.push(7);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::UInt32(v)) => {
            out.push(8);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::UInt64(v)) => {
            out.push(9);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Date32(v)) => {
            out.push(10);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::TimestampMicros(v)) => {
            out.push(11);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Float32(v)) => {
            out.push(12);
            let bits = if v.is_nan() {
                f32::NAN.to_bits()
            } else if *v == 0.0 {
                0.0f32.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Some(ScalarValue::Float64(v)) => {
            out.push(13);
            let bits = if v.is_nan() {
                f64::NAN.to_bits()
            } else if *v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Some(ScalarValue::Decimal128(v, p, s)) => {
            out.extend_from_slice(&[14, *p, *s as u8]);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Some(ScalarValue::Utf8(s)) => {
            out.push(15);
            out.extend_from_slice(&(s.len() as u64).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
        Some(ScalarValue::Binary(b)) => {
            out.push(16);
            out.extend_from_slice(&(b.len() as u64).to_le_bytes());
            out.extend_from_slice(b);
        }
        Some(other) => {
            out.push(255);
            let s = format!("{other:?}");
            out.extend_from_slice(&(s.len() as u64).to_le_bytes());
            out.extend_from_slice(s.as_bytes());
        }
    }
}

fn check_batch_nullability(schema: &Schema, batch: &RowVector) -> exn::Result<(), IoError> {
    if batch.columns.len() != schema.len() {
        exn::bail!(IoError::invalid_sql(format!(
            "DML staged batch column count {} does not match table schema {}",
            batch.columns.len(),
            schema.len()
        )));
    }
    for (col_idx, field) in schema.fields.iter().enumerate() {
        if field.nullable {
            continue;
        }
        let col = &batch.columns[col_idx];
        for r in 0..batch.num_rows {
            if batch.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                continue;
            }
            if col.is_null(r) {
                exn::bail!(IoError::invalid_sql(format!(
                    "NOT NULL constraint violated for column '{}'",
                    field.name
                )));
            }
        }
    }
    Ok(())
}

/// Stages updated/inserted `RowVector` batches into temporary Parquet files under a staging
/// directory co-located with `target_location`, ready for
/// [`crate::iceberg::IcebergDmlRequest::added_files`]. Enforces Iceberg field IDs, `NOT NULL`
/// constraints, and default partition-spec partitioning, with RAII cleanup on drop.
pub fn stage_dml_batches_to_parquet(
    meta: &DmlStagingMetadata,
    batches: &[RowVector],
    target_location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<StagedDmlFiles, IoError> {
    stage_dml_batches_inner(meta, batches, false, target_location, credentials)
}

/// Stages updated/inserted `RowVector` batches carrying a trailing nullable `Int64` Iceberg v3
/// `_row_id` lineage column (`field_id = 2147483540`) into temporary Parquet files. For Iceberg
/// v3 tables, preserves each updated row's `_row_id` (and allows `NULL` for newly inserted
/// `MERGE` rows) while omitting `_last_updated_sequence_number` so readers inherit the new
/// commit's sequence number. For Iceberg v2 tables, strips the trailing lineage column.
pub fn stage_dml_batches_with_row_ids(
    meta: &DmlStagingMetadata,
    batches: &[RowVector],
    target_location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<StagedDmlFiles, IoError> {
    stage_dml_batches_inner(meta, batches, true, target_location, credentials)
}

fn stage_dml_batches_inner(
    meta: &DmlStagingMetadata,
    batches: &[RowVector],
    has_trailing_row_id: bool,
    target_location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<StagedDmlFiles, IoError> {
    let mut writer = staging_writer(
        meta,
        has_trailing_row_id,
        target_location,
        credentials,
        None,
    )?;
    for batch in batches {
        writer.push_batch(batch)?;
    }
    writer.finish()
}

type PartitionValues = HashMap<String, Option<ScalarValue>>;

struct Part {
    writer: AdaptiveParquetWriter,
    memory: Option<ParquetMemory>,
    file: IcebergStagedFile,
}

/// Keeps only a bounded set of encoders open. Drop closes these before
/// removing the staging directory, including on a failed push or finish.
pub struct StagedDmlWriter<'a> {
    parts: BTreeMap<Vec<u8>, Part>,
    staged: StagedDmlFiles,
    memory: Option<&'a SinkMemoryReservations>,
    expected: Schema,
    schema: Arc<Schema>,
    ids: Vec<i32>,
    fields: Vec<IcebergField>,
    encoder: AdaptiveEncoderConfig,
    partition: Vec<goose_ir::PartitionConfig>,
    sources: Vec<(usize, Option<StoredType>)>,
    trailing: bool,
}

impl DmlStagingMetadata {
    pub fn writer<'a>(
        &self,
        location: &str,
        credentials: &StorageCredentials,
        memory: &'a SinkMemoryReservations,
    ) -> exn::Result<StagedDmlWriter<'a>, IoError> {
        staging_writer(self, true, location, credentials, Some(memory))
    }
}

fn staging_writer<'a>(
    meta: &DmlStagingMetadata,
    has_trailing_row_id: bool,
    target_location: &str,
    credentials: &StorageCredentials,
    memory: Option<&'a SinkMemoryReservations>,
) -> exn::Result<StagedDmlWriter<'a>, IoError> {
    check_dml_location_write_policy(target_location, credentials)?;
    let schema = &meta.schema;
    if meta.field_ids.len() != schema.len() || meta.ice_fields.len() != schema.len() {
        exn::bail!(IoError::internal(
            "Iceberg DML staging schema/field-id count mismatch"
        ));
    }
    let write_row_id = has_trailing_row_id && meta.format_version >= 3;
    if write_row_id && (schema.index_of("_row_id").is_some() || meta.field_ids.contains(&ROW_ID)) {
        exn::bail!(IoError::cas_conflict(
            "Reserved Iceberg lineage field conflicts with user schema: _row_id"
        ));
    }
    let expected_batch_schema = if has_trailing_row_id {
        let mut fields = schema.fields.to_vec();
        fields.push(goose_ir::Field::new(
            "_row_id",
            goose_ir::DataType::Int64,
            true,
        ));
        Schema::new(fields)
    } else {
        schema.clone()
    };
    let write_schema = if write_row_id {
        expected_batch_schema.clone()
    } else {
        schema.clone()
    };
    let write_field_ids: Vec<i32> = if write_row_id {
        let mut ids = meta.field_ids.clone();
        ids.push(ROW_ID);
        ids
    } else {
        meta.field_ids.clone()
    };
    let write_ice_fields: Vec<IcebergField> = if write_row_id {
        let mut fields = meta.ice_fields.clone();
        fields.push(IcebergField::new(ROW_ID, "_row_id", "long", false));
        fields
    } else {
        meta.ice_fields.clone()
    };
    let mut encoder_cfg = AdaptiveEncoderConfig::default();
    if write_row_id {
        encoder_cfg
            .column_encodings
            .entry("_row_id".into())
            .or_insert_with(|| "delta_binary_packed".into());
    }
    let part_configs = match meta.partition_spec.as_ref() {
        Some(spec) if !spec.fields.is_empty() => Some(
            spec.write_fields(&meta.ice_fields).ok_or_else(|| {
                IoError::invalid_sql(
                    "Iceberg partition spec has an unsupported or missing source column for DML writes",
                )
            })?,
        ),
        _ => None,
    };

    let owner = if crate::is_remote_uri(target_location) {
        let temp = tempfile::Builder::new()
            .prefix("goose-dml-")
            .tempdir()
            .map_err(|e| {
                IoError::internal(format!("Failed to create remote DML staging dir: {e}"))
            })?;
        StagingDirOwner::Temp(temp)
    } else {
        let local_table = crate::opendal_store::local_path_from_location(target_location)?;
        let run_id = crate::sink::new_run_id();
        let dir = local_table
            .join("metadata")
            .join(format!(".goose-dml-{run_id}"));
        credentials
            .location_policy()
            .check_write_path(&dir.to_string_lossy())?;
        std::fs::create_dir_all(&dir).map_err(|e| crate::local_access_error(&dir, e))?;
        StagingDirOwner::Local(dir)
    };
    let part_configs = part_configs.unwrap_or_default();
    let mut sources = Vec::with_capacity(part_configs.len());
    for cfg in &part_configs {
        let idx = schema.index_of(&cfg.source_col).ok_or_else(|| {
            IoError::invalid_sql(format!(
                "Partition source column '{}' not found in table schema",
                cfg.source_col
            ))
        })?;
        sources.push((idx, write_ice_fields[idx].stored_type()));
    }

    Ok(StagedDmlWriter {
        parts: BTreeMap::new(),
        staged: StagedDmlFiles {
            staging_dir: Some(owner),
            files: Vec::new(),
        },
        memory,
        expected: expected_batch_schema,
        schema: Arc::new(write_schema),
        ids: write_field_ids,
        fields: write_ice_fields,
        encoder: encoder_cfg,
        partition: part_configs,
        sources,
        trailing: has_trailing_row_id,
    })
}

impl StagedDmlWriter<'_> {
    pub fn push_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        crate::iceberg::dml::checkpoint()?;
        check_batch_nullability(&self.expected, batch)?;
        if self.trailing
            && batch
                .columns
                .last()
                .is_none_or(|c| c.data_type() != goose_ir::DataType::Int64)
        {
            exn::bail!(IoError::internal(
                "Iceberg DML staged _row_id column must have type BIGINT"
            ));
        }
        let dense = batch.compact();
        if dense.num_rows == 0 {
            return Ok(());
        }
        let compacted = if dense.columns.len() != self.schema.len() {
            RowVector::new(
                Arc::clone(&self.schema),
                dense.columns[..self.schema.len()].to_vec(),
            )
            .map_err(IoError::from_vector)?
        } else {
            dense
        };
        if self.partition.is_empty() {
            return self.write(Vec::new(), HashMap::new(), &compacted);
        }
        let part_configs = &self.partition;
        let mut partitions: BTreeMap<Vec<u8>, (PartitionValues, Vec<u32>)> = BTreeMap::new();
        let mut key_buf = Vec::new();
        let mut transformed_vals: Vec<Option<ScalarValue>> = Vec::with_capacity(part_configs.len());
        for r in 0..compacted.num_rows {
            key_buf.clear();
            transformed_vals.clear();
            for (cfg, &(col_idx, stored)) in part_configs.iter().zip(&self.sources) {
                let raw = compacted.columns[col_idx].get_scalar(r);
                let transformed = transform_stored_value(stored, cfg.transform, raw)?;
                let opt = if transformed.is_null() {
                    None
                } else {
                    Some(transformed)
                };
                append_partition_key_bytes(&mut key_buf, opt.as_ref());
                transformed_vals.push(opt);
            }
            let r_u32 = u32::try_from(r)
                .map_err(|_| IoError::overflow("Batch row index exceeds u32::MAX"))?;
            if let Some((_, rows)) = partitions.get_mut(key_buf.as_slice()) {
                rows.push(r_u32);
            } else {
                let mut part_map = HashMap::with_capacity(part_configs.len());
                for (cfg, opt) in part_configs.iter().zip(transformed_vals.drain(..)) {
                    part_map.insert(cfg.partition_field_name.clone(), opt);
                }
                partitions.insert(key_buf.clone(), (part_map, vec![r_u32]));
            }
        }
        for (key, (values, rows)) in partitions {
            if rows.len() == compacted.num_rows {
                // `r` is visited strictly ascending `0..compacted.num_rows` with at most one push
                // per row, so `rows.len() == compacted.num_rows` guarantees the full dense batch.
                debug_assert!(
                    compacted.selection.is_none()
                        && rows.iter().enumerate().all(|(i, &idx)| idx as usize == i)
                );
                self.write(key, values, &compacted)?;
            } else {
                self.write(key, values, &compacted.take(&rows))?;
            }
        }
        Ok(())
    }

    fn write(
        &mut self,
        key: Vec<u8>,
        values: PartitionValues,
        batch: &RowVector,
    ) -> exn::Result<(), IoError> {
        crate::iceberg::dml::checkpoint()?;
        if !self.parts.contains_key(&key) {
            // Cap file descriptors even on high-cardinality partition specs.
            const MAX_OPEN_PARTS: usize = 8;
            if self.parts.len() == MAX_OPEN_PARTS {
                self.close_parts()?;
            }
            let idx = self.staged.files.len() + self.parts.len();
            let relative_name = format!("dml-staged-{idx:05}.parquet");
            let staged_path = self
                .staged
                .staging_dir
                .as_ref()
                .expect("active writer")
                .path()
                .join(&relative_name);
            let memory = self
                .memory
                .map(|m| ParquetMemory::new(m, &self.schema))
                .transpose()?;
            let mut writer = AdaptiveParquetWriter::new_with_field_ids(
                &staged_path,
                &self.schema,
                self.encoder.clone(),
                Some(&self.ids),
            )?
            .require_new_file();
            writer.transform_arrow_schema(|plan, schema| {
                crate::iceberg::nested_parquet::apply_iceberg_types_to_arrow_schema(
                    plan,
                    schema,
                    &self.fields,
                )
            })?;
            let file = IcebergStagedFile {
                staged_path,
                relative_name,
                partition_values: values,
                rows_written: 0,
                bytes_written: 0,
                remote_uri: None,
                precomputed_stats: None,
            };
            self.parts.insert(
                key.clone(),
                Part {
                    writer,
                    memory,
                    file,
                },
            );
        }
        let part = self.parts.get_mut(&key).expect("open partition");
        if let Some(memory) = &mut part.memory {
            memory.write(&mut part.writer, batch, false, &mut || Ok(false))?;
        } else {
            part.writer.write_batch(batch)?;
        }
        part.file.rows_written = part
            .file
            .rows_written
            .checked_add(batch.num_rows as u64)
            .ok_or_else(|| IoError::overflow("Staged DML row count overflow"))?;
        Ok(())
    }

    fn close_parts(&mut self) -> exn::Result<(), IoError> {
        for (_, mut part) in std::mem::take(&mut self.parts) {
            crate::iceberg::dml::checkpoint()?;
            part.file.bytes_written = part.writer.finish()?.bytes_written;
            self.staged.files.push(part.file);
        }
        Ok(())
    }

    pub fn finish(mut self) -> exn::Result<StagedDmlFiles, IoError> {
        self.close_parts()?;
        Ok(self.staged)
    }
}

pub(crate) struct StagedIngestCtx<'a> {
    pub(crate) backend: &'a CompactBackend,
    pub(crate) base_uri: &'a str,
    pub(crate) ir_schema: &'a Schema,
    pub(crate) active_schema: &'a IcebergSchema,
    pub(crate) spec_id: i32,
    pub(crate) part_spec: Option<&'a PartitionSpec>,
    pub(crate) next_snap: i64,
    pub(crate) next_seq: i64,
    pub(crate) commit_id: &'a str,
    pub(crate) live_keys: &'a HashMap<FileRefKey, usize>,
}

fn validate_claimed_rows(claimed: u64, actual: i64) -> exn::Result<(), IoError> {
    if actual < 0 || u64::try_from(actual) != Ok(claimed) {
        exn::bail!(IoError::data_corruption(format!(
            "Staged DML file row count mismatch: claimed {claimed}, footer reported {actual}"
        )));
    }
    Ok(())
}

/// Validates and ingests a staged data file into the new DML snapshot, returning `None` if a
/// local staged file legitimately has zero rows. Validates stats, row counts, URI containment,
/// and partition values BEFORE moving or uploading any bytes.
pub(crate) fn ingest_staged_file(
    ctx: &StagedIngestCtx<'_>,
    idx: usize,
    staged: &IcebergStagedFile,
    seen_remote_uris: &mut HashSet<String>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<Option<TrackedManifestEntry>, IoError> {
    validate_relative_file(Path::new(&staged.relative_name))?;
    let format = IcebergDataFormat::of_path(&staged.relative_name);
    let (data_uri, stats, file_len) = match ctx.backend {
        CompactBackend::Local(dir) => {
            if staged.remote_uri.is_some() {
                exn::bail!(IoError::invalid_sql(
                    "Local Iceberg DML commit cannot reference a remote staged file URI"
                ));
            }
            // Always verify actual local file footer/catalog stats before moving.
            let stats =
                compute_data_file_stats(&staged.staged_path, ctx.ir_schema, ctx.active_schema)?;
            validate_claimed_rows(staged.rows_written, stats.record_count)?;
            validate_staged_partition_map(
                &staged.partition_values,
                ctx.active_schema,
                ctx.part_spec,
                Some(&stats),
            )?;
            if stats.record_count == 0 {
                return Ok(None);
            }
            let rel = format!(
                "data/dml-{}-{}-{idx:05}.{}",
                ctx.next_snap,
                ctx.commit_id,
                format.extension()
            );
            let dst = dir.join(&rel);
            move_file(&staged.staged_path, &dst)?;
            guard.track_local_path(dst.clone());
            let len = i64::try_from(
                std::fs::metadata(&dst)
                    .map_err(|e| crate::local_access_error(&dst, e))?
                    .len(),
            )
            .map_err(|_| IoError::overflow("Staged data file size overflow"))?;
            (child_uri(ctx.base_uri, &rel), stats, len)
        }
        CompactBackend::Remote { io, store, .. } => {
            if let Some(remote_uri) = staged.remote_uri.as_deref() {
                let canonical = crate::canonicalize_remote_uri(remote_uri)?;
                let canonical_base = crate::canonicalize_remote_uri(ctx.base_uri)?;
                let data_prefix = format!("{}/data/", canonical_base.trim_end_matches('/'));
                if !canonical.starts_with(&data_prefix) {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file URI must reside under the table data/ directory"
                    ));
                }
                if IcebergDataFormat::of_path(&canonical) != format {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file extension does not match relative_name format"
                    ));
                }
                let remote_key = ctx.backend.file_key(ctx.base_uri, &canonical);
                if ctx.live_keys.contains_key(&remote_key) {
                    io.retain_uncertain_uploads([canonical.as_str()]);
                    exn::bail!(IoError::cas_conflict(
                        "Remote staged DML file URI is already live in base snapshot"
                    ));
                }
                if !seen_remote_uris.insert(canonical.clone()) {
                    exn::bail!(IoError::cas_conflict(
                        "Duplicate remote staged DML file URI"
                    ));
                }
                let stats = staged.precomputed_stats.as_ref().ok_or_else(|| {
                    IoError::invalid_sql("Remote staged DML file requires precomputed_stats")
                })?;
                validate_precomputed_footer_stats(stats, ctx.active_schema)?;
                validate_claimed_rows(staged.rows_written, stats.record_count)?;
                validate_staged_partition_map(
                    &staged.partition_values,
                    ctx.active_schema,
                    ctx.part_spec,
                    Some(stats),
                )?;
                if stats.record_count == 0 {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file must contain at least one row"
                    ));
                }
                if staged.bytes_written == 0 {
                    exn::bail!(IoError::invalid_sql(
                        "Remote staged DML file must record positive bytes_written"
                    ));
                }
                let len = i64::try_from(staged.bytes_written)
                    .map_err(|_| IoError::overflow("Remote staged file size overflow"))?;
                (canonical, stats.clone(), len)
            } else {
                let stats =
                    compute_data_file_stats(&staged.staged_path, ctx.ir_schema, ctx.active_schema)?;
                validate_claimed_rows(staged.rows_written, stats.record_count)?;
                validate_staged_partition_map(
                    &staged.partition_values,
                    ctx.active_schema,
                    ctx.part_spec,
                    Some(&stats),
                )?;
                if stats.record_count == 0 {
                    return Ok(None);
                }
                let bytes = AdmittedFile::read_file(&staged.staged_path)
                    .map_err(|e| crate::local_access_error(&staged.staged_path, e))?;
                let len = i64::try_from(bytes.len())
                    .map_err(|_| IoError::overflow("Uploaded staged file size overflow"))?;
                let rel = format!(
                    "data/dml-{}-{}-{idx:05}.{}",
                    ctx.next_snap,
                    ctx.commit_id,
                    format.extension()
                );
                let uri = child_uri(ctx.base_uri, &rel);
                let st = Arc::clone(store);
                let dst = uri.clone();
                guard.track_remote_uri(uri.clone());
                crate::object_store::run_io_on(&store.host, async move {
                    st.write_all(&dst, bytes).await
                })?;
                (uri, stats, len)
            }
        }
    };
    Ok(Some(TrackedManifestEntry {
        spec_id: ctx.spec_id,
        effective_seq: ctx.next_seq,
        legacy_mixed_manifest: false,
        source_manifest: None,
        entry: ManifestEntry {
            status: 1,
            snapshot_id: Some(ctx.next_snap),
            sequence_number: Some(ctx.next_seq),
            file_sequence_number: Some(ctx.next_seq),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: data_uri,
                file_format: format.manifest_name().to_owned(),
                partition: staged.partition_values.clone(),
                record_count: stats.record_count,
                file_size_in_bytes: file_len,
                column_sizes: stats.column_sizes,
                value_counts: stats.value_counts,
                null_value_counts: stats.null_value_counts,
                nan_value_counts: stats.nan_value_counts,
                lower_bounds: stats.lower_bounds,
                upper_bounds: stats.upper_bounds,
                split_offsets: stats.split_offsets,
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        },
    }))
}
