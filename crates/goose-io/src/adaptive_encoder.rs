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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::RowVector;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Encoding;
use parquet::basic::LogicalType;
use parquet::file::metadata::KeyValue;
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;

use crate::IoError;
use crate::arrow_batch::to_record_batch;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::nested_parquet::VARIANT_EXTENSION;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;
use crate::local_io::AdmittedFile;
use crate::parquet_writer::CrcWriter;
use crate::parquet_writer::to_arrow_schema_with_field_ids;

mod budget;
pub(crate) mod parallel;
mod plan;

pub(crate) use budget::ParquetMemory;

const SAMPLE_BYTES: usize = 4 << 20;
const SAMPLE_ROWS: usize = 4096;
const PROBE_BYTES: usize = 16 << 10;
const GROUP_BUFFER_MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_DICTIONARY_PAGE_BYTES: usize = 2 * 1024 * 1024;
const MIN_DATA_PAGE_BYTES: usize = 128 * 1024;
const MAX_DATA_PAGE_BYTES: usize = 1024 * 1024;
const MORSEL_ALIGNMENT: usize = 4_096;

/// High-level optimization profile for the adaptive Parquet encoder.
pub use goose_ir::ParquetEncoderProfile as EncoderProfile;
pub use plan::AdaptiveEncoderConfig;
pub use plan::ColumnEncodeDecision;
pub use plan::ColumnProfile;
pub use plan::ParquetEncodePlan;
pub use plan::ParquetEncodeReport;
pub use plan::ParquetFileWriteSummary;
pub(crate) use plan::encoder_profile_serde;
use plan::group_rows;
use plan::measure;
pub use plan::parse_encoder_profile;
pub use plan::plan_parquet_encoding;
use plan::sample_rows;

enum AdaptiveTarget {
    Remote(crate::opendal_store::upload::Upload),
    File {
        path: PathBuf,
        exclusive_create: bool,
    },
    Memory,
}

impl AdaptiveTarget {
    fn path(&self) -> Option<&Path> {
        match self {
            Self::File { path, .. } => Some(path.as_path()),
            Self::Remote(_) | Self::Memory => None,
        }
    }
}

enum ActiveAdaptiveArrowWriter {
    Remote(CrcWriter<crate::opendal_store::upload::Upload>),
    File(CrcWriter<AdmittedFile>),
    Memory(CrcWriter<Vec<u8>>),
}

impl ActiveAdaptiveArrowWriter {
    fn write_record_batch(&mut self, rb: &arrow_array::RecordBatch) -> exn::Result<(), IoError> {
        match self {
            Self::Remote(w) => w.write(rb),
            Self::File(w) => w.write(rb),
            Self::Memory(w) => w.write(rb),
        }
        .map_err(|e| {
            crate::parquet_writer::storage_error(&e)
                .unwrap_or_else(|| IoError::data_corruption(format!("Parquet write error: {e}")))
                .into()
        })
    }

    fn bytes_written(&self) -> u64 {
        match self {
            Self::Remote(w) => (w.bytes_written() + w.in_progress_size()) as u64,
            Self::File(w) => (w.bytes_written() + w.in_progress_size()) as u64,
            Self::Memory(w) => (w.bytes_written() + w.in_progress_size()) as u64,
        }
    }

    fn flush(&mut self) -> parquet::errors::Result<()> {
        match self {
            Self::Remote(w) => w.flush(),
            Self::File(w) => w.flush(),
            Self::Memory(w) => w.flush(),
        }
    }

    fn active_work(&self) -> usize {
        match self {
            Self::Remote(w) => w.memory_size().saturating_add(w.in_progress_size()),
            Self::File(w) => w.memory_size().saturating_add(w.in_progress_size()),
            Self::Memory(w) => w.memory_size().saturating_add(w.in_progress_size()),
        }
    }

    fn state_counts(&self) -> (usize, usize, usize) {
        match self {
            Self::Remote(w) => (w.flushed_row_groups().len(), w.in_progress_rows(), 0),
            Self::File(w) => (w.flushed_row_groups().len(), w.in_progress_rows(), 0),
            Self::Memory(w) => (
                w.flushed_row_groups().len(),
                w.in_progress_rows(),
                w.inner().capacity(),
            ),
        }
    }
}

enum WriterState {
    Buffering {
        target: AdaptiveTarget,
        batches: Vec<RowVector>,
        rows: usize,
        est_bytes: usize,
        immediate: bool,
    },
    Serial {
        writer: Box<ActiveAdaptiveArrowWriter>,
        path: Option<PathBuf>,
    },
    Parallel {
        groups: parallel::ParallelGroups,
        path: Option<PathBuf>,
        batches: Vec<RowVector>,
        rows: usize,
        est_bytes: usize,
    },
    Failed,
}

fn field_extension(field: &arrow_schema::Field) -> Option<LogicalType> {
    field
        .metadata()
        .get("ARROW:extension:name")
        .and_then(|name| match name.as_str() {
            VARIANT_EXTENSION => Some(LogicalType::variant(Some(1))),
            "arrow.json" => Some(LogicalType::Json),
            "arrow.uuid" => Some(LogicalType::Uuid),
            _ => None,
        })
}

fn has_any_extension(field: &arrow_schema::Field) -> bool {
    if field_extension(field).is_some() {
        return true;
    }
    match field.data_type() {
        ArrowDataType::Struct(children) => children.iter().any(|c| has_any_extension(c)),
        ArrowDataType::List(elem)
        | ArrowDataType::LargeList(elem)
        | ArrowDataType::FixedSizeList(elem, _) => has_any_extension(elem),
        ArrowDataType::Map(entries, _) => has_any_extension(entries),
        _ => false,
    }
}

fn annotate_parquet_type(
    field: &parquet::schema::types::TypePtr,
    source: &arrow_schema::Field,
) -> parquet::errors::Result<parquet::schema::types::TypePtr> {
    if let Some(logical) = field_extension(source) {
        let info = field.get_basic_info();
        if matches!(logical, LogicalType::Variant(_)) {
            return Type::group_type_builder(field.name())
                .with_repetition(info.repetition())
                .with_logical_type(Some(logical))
                .with_id(info.has_id().then(|| info.id()))
                .with_fields(field.get_fields().to_vec())
                .build()
                .map(Arc::new);
        }
        return Type::primitive_type_builder(field.name(), field.get_physical_type())
            .with_length(if logical == LogicalType::Uuid { 16 } else { -1 })
            .with_repetition(info.repetition())
            .with_logical_type(Some(logical))
            .with_id(info.has_id().then(|| info.id()))
            .build()
            .map(Arc::new);
    }
    if !has_any_extension(source) || !field.is_group() {
        return Ok(Arc::clone(field));
    }
    let info = field.get_basic_info();
    let rebuild_group = |fields: Vec<parquet::schema::types::TypePtr>| {
        let builder = Type::group_type_builder(field.name())
            .with_repetition(info.repetition())
            .with_logical_type(info.logical_type_ref().cloned())
            .with_converted_type(info.converted_type())
            .with_id(info.has_id().then(|| info.id()))
            .with_fields(fields);
        builder.build().map(Arc::new)
    };
    match source.data_type() {
        ArrowDataType::Struct(children) => {
            let fields = field
                .get_fields()
                .iter()
                .zip(children)
                .map(|(pq_child, arrow_child)| annotate_parquet_type(pq_child, arrow_child))
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            rebuild_group(fields)
        }
        ArrowDataType::List(elem)
        | ArrowDataType::LargeList(elem)
        | ArrowDataType::FixedSizeList(elem, _) => {
            if let [rep] = field.get_fields()
                && rep.is_group()
                && let [elem_pq] = rep.get_fields()
            {
                let new_elem = annotate_parquet_type(elem_pq, elem)?;
                let rep_info = rep.get_basic_info();
                let new_rep = Type::group_type_builder(rep.name())
                    .with_repetition(rep_info.repetition())
                    .with_logical_type(rep_info.logical_type_ref().cloned())
                    .with_converted_type(rep_info.converted_type())
                    .with_id(rep_info.has_id().then(|| rep_info.id()))
                    .with_fields(vec![new_elem])
                    .build()
                    .map(Arc::new)?;
                rebuild_group(vec![new_rep])
            } else {
                Ok(Arc::clone(field))
            }
        }
        ArrowDataType::Map(entries, _) => {
            if let [rep] = field.get_fields()
                && rep.is_group()
            {
                let new_rep = annotate_parquet_type(rep, entries)?;
                rebuild_group(vec![new_rep])
            } else {
                Ok(Arc::clone(field))
            }
        }
        _ => Ok(Arc::clone(field)),
    }
}

// Restore extension annotations recursively, including VARIANT groups.
fn annotated_schema(arrow: &ArrowSchema) -> exn::Result<Option<SchemaDescriptor>, IoError> {
    if !arrow.fields.iter().any(|f| has_any_extension(f)) {
        return Ok(None);
    }
    let invalid = |e| IoError::internal(format!("Invalid Parquet schema: {e}"));
    let converted = ArrowSchemaConverter::new()
        .convert(arrow)
        .map_err(invalid)?;
    let root = converted.root_schema();
    let fields = root
        .get_fields()
        .iter()
        .zip(&arrow.fields)
        .map(|(field, source)| annotate_parquet_type(field, source))
        .collect::<parquet::errors::Result<Vec<_>>>()
        .map_err(invalid)?;
    let root = Type::group_type_builder(root.name())
        .with_fields(fields)
        .build()
        .map_err(invalid)?;
    Ok(Some(SchemaDescriptor::new(Arc::new(root))))
}

/// Streaming Parquet writer with deterministic schema and profile-based layout.
pub struct AdaptiveParquetWriter {
    state: WriterState,
    schema: Schema,
    arrow_schema: Arc<ArrowSchema>,
    config: AdaptiveEncoderConfig,
    start_instant: Instant,
    total_rows: u64,
    total_uncomp_est_bytes: u64,
    plan: ParquetEncodePlan,
    profiles: Vec<ColumnProfile>,
    sorting_columns: Vec<SortingColumn>,
    /// Encoded partition columns of the dataset the file belongs to.
    partition_columns: Option<String>,
    bounded_work_bytes: Option<usize>,
}

impl AdaptiveParquetWriter {
    /// Records the partition columns of the dataset in the footer. A dataset without rows has no
    /// partition directories that could state them.
    pub(crate) fn set_partition_columns(&mut self, columns: &[String]) {
        self.partition_columns = crate::dataset_layout::encode_cas_partition_columns(columns);
    }

    pub(crate) fn set_sort_order(&mut self, order: &[crate::sink::SortFieldWire]) {
        // Only a contiguous prefix of the declared ordering is valid after projection.
        self.sorting_columns = order
            .iter()
            .map_while(|key| {
                Some(SortingColumn {
                    column_idx: self.schema.index_of(&key.0.name)?.try_into().ok()?,
                    descending: !key.0.asc,
                    nulls_first: key.0.nulls_first,
                })
            })
            .collect();
    }

    /// Apply the Iceberg logical types before opening either a serial or a parallel writer.
    pub fn set_iceberg_types(&mut self, columns: &[IcebergField]) -> exn::Result<(), IoError> {
        if self.total_rows != 0 || !matches!(self.state, WriterState::Buffering { .. }) {
            exn::bail!(IoError::invalid_sql(
                "Cannot change Parquet types after writing"
            ));
        }
        if columns.len() != self.arrow_schema.fields.len() {
            exn::bail!(IoError::internal(
                "Iceberg and Parquet schema widths differ"
            ));
        }
        if !columns
            .iter()
            .zip(&self.arrow_schema.fields)
            .any(|(c, field)| {
                c.ty.as_primitive().is_none()
                    || c.stored_type().is_some()
                    || matches!(
                        c.ty.as_primitive(),
                        Some("time" | "timestamptz" | "variant")
                    )
                    || matches!(field_extension(field), Some(LogicalType::Variant(_)))
            })
        {
            return Ok(());
        }
        for column in columns {
            // Length-prefixed encodings do not apply to fixed-width storage.
            if matches!(
                column.stored_type(),
                Some(StoredType::Uuid | StoredType::Fixed(_))
            ) && let Some(decision) = self.plan.columns.iter().find(|c| c.column == column.name)
                && decision.fallback_encoding == Encoding::DELTA_LENGTH_BYTE_ARRAY.to_string()
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Parquet encoding '{}' is unsupported for Iceberg column '{}' ({})",
                    decision.fallback_encoding, column.name, column.ty
                )));
            }
        }
        let schema = Arc::make_mut(&mut self.arrow_schema);
        let mut fields = schema.fields.to_vec();
        for (field, column) in fields.iter_mut().zip(columns) {
            if matches!(column.ty.as_primitive(), None | Some("variant")) {
                if !matches!(
                    field_extension(field),
                    Some(LogicalType::Json | LogicalType::Variant(_))
                ) {
                    exn::bail!(IoError::internal("Incompatible nested Iceberg column type"));
                }
                *field =
                    Arc::new(crate::iceberg::nested_parquet::iceberg_field_to_arrow_field(column)?);
                continue;
            }
            let ty = match (column.ty.as_primitive(), field.data_type()) {
                (Some(name), ty) if let Some(stored) = StoredType::parse(name) => {
                    match (stored, ty) {
                        (StoredType::Uuid, ArrowDataType::Utf8) => {
                            Arc::make_mut(field)
                                .metadata_mut()
                                .insert("ARROW:extension:name", "arrow.uuid");
                            ArrowDataType::FixedSizeBinary(16)
                        }
                        (StoredType::Fixed(width), ArrowDataType::Binary) => {
                            ArrowDataType::FixedSizeBinary(width as i32)
                        }
                        (
                            StoredType::TimestampNanos { utc },
                            ArrowDataType::Timestamp(TimeUnit::Microsecond, _),
                        ) => ArrowDataType::Timestamp(
                            TimeUnit::Nanosecond,
                            utc.then(|| "UTC".into()),
                        ),
                        _ => exn::bail!(IoError::internal("Incompatible Iceberg column type")),
                    }
                }
                (Some("string"), ArrowDataType::Struct(_))
                    if matches!(field_extension(field), Some(LogicalType::Variant(_))) =>
                {
                    Arc::make_mut(field)
                        .metadata_mut()
                        .insert("ARROW:extension:name", "arrow.json");
                    ArrowDataType::Utf8
                }
                (Some("time"), ArrowDataType::Int64) => {
                    ArrowDataType::Time64(TimeUnit::Microsecond)
                }
                (Some("timestamptz"), ArrowDataType::Timestamp(TimeUnit::Microsecond, _)) => {
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
                (Some("time" | "timestamptz"), _) => {
                    exn::bail!(IoError::internal("Incompatible Iceberg temporal column"))
                }
                _ => continue,
            };
            *field = Arc::new(field.as_ref().clone().with_data_type(ty));
        }
        schema.fields = fields.into();
        Ok(())
    }

    pub fn new(
        path: impl AsRef<Path>,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
    ) -> exn::Result<Self, IoError> {
        Self::new_with_field_ids(path, schema, config, None)
    }

    pub(crate) fn new_remote(
        upload: crate::opendal_store::upload::Upload,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(AdaptiveTarget::Remote(upload), schema, config, field_ids)
    }

    pub(crate) fn finish_remote(
        mut self,
    ) -> exn::Result<
        (
            String,
            ParquetFileWriteSummary,
            parquet::file::metadata::ParquetMetaData,
        ),
        IoError,
    > {
        if matches!(self.state, WriterState::Failed) {
            exn::bail!(IoError::data_corruption(
                "Cannot finish a failed Parquet upload"
            ))
        }
        if matches!(self.state, WriterState::Parallel { .. }) {
            let parallel::Output::Remote(mut writer) = self.finish_parallel()? else {
                unreachable!("remote upload")
            };
            let metadata = writer
                .finish()
                .map_err(crate::parquet_writer::write_error)?;
            let uri = crate::opendal_store::upload::ObjectWriter::complete(writer.inner_mut())?;
            return Ok((
                uri,
                self.build_summary(PathBuf::new(), writer.bytes_written() as u64),
                metadata,
            ));
        }
        if matches!(self.state, WriterState::Buffering { .. }) {
            self.initialize_writer()?;
        }
        let WriterState::Serial { writer, .. } =
            std::mem::replace(&mut self.state, WriterState::Failed)
        else {
            unreachable!("remote upload")
        };
        let ActiveAdaptiveArrowWriter::Remote(mut writer) = *writer else {
            unreachable!("remote upload")
        };
        let metadata = writer
            .finish()
            .map_err(crate::parquet_writer::write_error)?;
        let uri = crate::opendal_store::upload::ObjectWriter::complete(writer.inner_mut())?;
        Ok((
            uri,
            self.build_summary(PathBuf::new(), writer.bytes_written() as u64),
            metadata,
        ))
    }

    /// Creates an in-memory adaptive Parquet writer that encodes directly into a `Vec<u8>` with
    /// zero local filesystem touches (`finish_to_vec`).
    pub fn new_in_memory(
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(AdaptiveTarget::Memory, schema, config, field_ids)
    }

    /// Creates an adaptive Parquet writer that embeds explicit `PARQUET:field_id` metadata
    /// on each column (required for cross-engine Apache Iceberg interoperability).
    pub fn new_with_field_ids(
        path: impl AsRef<Path>,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(
            AdaptiveTarget::File {
                path: path.as_ref().to_path_buf(),
                exclusive_create: false,
            },
            schema,
            config,
            field_ids,
        )
    }

    fn with_target(
        target: AdaptiveTarget,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, field_ids)?);
        let plan = plan_parquet_encoding(schema, &config)?;
        Ok(Self {
            state: WriterState::Buffering {
                target,
                batches: Vec::new(),
                rows: 0,
                est_bytes: 0,
                immediate: false,
            },
            schema: schema.clone(),
            arrow_schema,
            config,
            start_instant: Instant::now(),
            total_rows: 0,
            total_uncomp_est_bytes: 0,
            plan,
            profiles: Vec::new(),
            sorting_columns: Vec::new(),
            partition_columns: None,
            bounded_work_bytes: None,
        })
    }

    pub(crate) fn without_sampling(mut self) -> Self {
        if let WriterState::Buffering { immediate, .. } = &mut self.state {
            *immediate = true;
        }
        self
    }

    /// Atomically reserve a new shard when the first row group is flushed.
    pub(crate) fn require_new_file(mut self) -> Self {
        if let WriterState::Buffering {
            target: AdaptiveTarget::File {
                exclusive_create, ..
            },
            ..
        } = &mut self.state
        {
            *exclusive_create = true;
        }
        self
    }

    fn checked_batch(&self, batch: &RowVector) -> exn::Result<RowVector, IoError> {
        if matches!(self.state, WriterState::Failed) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Adaptive Parquet writer previously failed",
            )));
        }
        if batch.columns.len() != self.schema.len()
            || batch
                .columns
                .iter()
                .zip(&self.schema.fields)
                .any(|(column, field)| column.data_type() != field.data_type)
        {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet batch column types do not match the writer schema",
            )));
        }
        Ok(batch.compact())
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        let compact = self.checked_batch(batch)?;
        if compact.num_rows == 0 {
            return Ok(());
        }
        let rows = compact.num_rows;
        let est_bytes = estimate_batch_bytes(&compact);
        let res = match &mut self.state {
            WriterState::Buffering {
                batches,
                rows: buffered_rows,
                est_bytes: buffered_est_bytes,
                immediate,
                ..
            } => {
                if *immediate {
                    self.initialize_writer()
                        .and_then(|()| self.write_compact(&compact, est_bytes))
                } else {
                    *buffered_rows += compact.num_rows;
                    *buffered_est_bytes = buffered_est_bytes.saturating_add(est_bytes);
                    batches.push(compact);
                    let br = *buffered_rows;
                    let bb = *buffered_est_bytes;
                    if self.sampling_window_open(br, bb) {
                        Ok(())
                    } else {
                        self.initialize_writer()
                    }
                }
            }
            WriterState::Serial { .. } => self.write_compact(&compact, est_bytes),
            WriterState::Parallel { .. } => Err(exn::Exn::new(IoError::internal(
                "Cannot write serial batches to a parallel Parquet writer",
            ))),
            WriterState::Failed => unreachable!("checked above"),
        };
        if res.is_err() {
            self.state = WriterState::Failed;
        } else {
            self.total_rows += rows as u64;
            self.total_uncomp_est_bytes =
                self.total_uncomp_est_bytes.saturating_add(est_bytes as u64);
        }
        res
    }

    fn sampling_window_open(&self, buffered_rows: usize, buffered_est_bytes: usize) -> bool {
        let sample_bytes = match self.bounded_work_bytes {
            Some(work) if work / self.schema.len().max(1) < 64 * 1024 => 0,
            Some(work) => SAMPLE_BYTES.min(work / 8),
            None => SAMPLE_BYTES,
        };
        buffered_rows < SAMPLE_ROWS.min(self.plan.chosen_row_group_rows)
            && buffered_est_bytes < sample_bytes
    }

    fn write_compact(&mut self, batch: &RowVector, bytes: usize) -> exn::Result<(), IoError> {
        let rb = to_record_batch(&self.arrow_schema, batch)?;
        let WriterState::Serial { writer, .. } = &mut self.state else {
            unreachable!("writer initialized");
        };
        // A leading null can make the native byte limit underestimate a wide batch.
        let target = usize::try_from(self.config.target_row_group_bytes)
            .unwrap_or(usize::MAX)
            .max(1);
        if bytes <= target || self.config.row_group_rows_override.is_some() {
            return writer.write_record_batch(&rb);
        }
        let rows = batch.num_rows;
        let step = rows.div_ceil(bytes.div_ceil(target));
        for start in (0..rows).step_by(step) {
            writer.write_record_batch(&rb.slice(start, step.min(rows - start)))?;
        }
        Ok(())
    }

    pub fn rows_written(&self) -> u64 {
        self.total_rows
    }

    /// Estimated output size, including pending row groups.
    pub fn estimated_bytes_written(&self) -> u64 {
        match &self.state {
            WriterState::Serial { writer, .. } => writer.bytes_written(),
            WriterState::Parallel {
                groups, est_bytes, ..
            } => groups.bytes_written().saturating_add(*est_bytes as u64),
            WriterState::Buffering { est_bytes, .. } => *est_bytes as u64,
            WriterState::Failed => 0,
        }
    }

    pub fn path(&self) -> &Path {
        match &self.state {
            WriterState::Buffering { target, .. } => target.path().unwrap_or(Path::new("")),
            WriterState::Serial { path, .. } | WriterState::Parallel { path, .. } => {
                path.as_deref().unwrap_or(Path::new(""))
            }
            WriterState::Failed => Path::new(""),
        }
    }

    fn properties_for(
        &mut self,
        buffered_batches: &[RowVector],
    ) -> exn::Result<WriterProperties, IoError> {
        let rows = sample_rows(buffered_batches);
        let width = self.schema.len().max(1);
        let work = self
            .bounded_work_bytes
            .map(|n| n / width)
            .unwrap_or(usize::MAX);
        let emergency = work < 256 * 1024;
        let fast = self.config.profile == EncoderProfile::FastQuery;
        let mut blooms = Vec::new();
        let mut total = 0u64;
        let mut widest = 1;
        let auto = |v: &String| v.trim().eq_ignore_ascii_case("auto");
        for (idx, (field, column)) in self
            .schema
            .fields
            .iter()
            .zip(&mut self.plan.columns)
            .enumerate()
        {
            if emergency {
                column.data_page_size_limit = column.data_page_size_limit.min((work / 8).max(1024));
                column.statistics = "CHUNK".into();
                if work < 64 * 1024
                    && column.dictionary_enabled
                    && self
                        .config
                        .column_encodings
                        .get(&field.name)
                        .is_none_or(auto)
                {
                    column.dictionary_enabled = false;
                    column.dictionary_page_size_limit = 0;
                    column.encoding.clone_from(&column.fallback_encoding);
                    column.reason.push_str("; dict=off(memory limit)");
                }
            }
            if rows == 0 {
                continue;
            }
            let arrow = self.arrow_schema.field(idx);
            if matches!(
                arrow.data_type(),
                ArrowDataType::Struct(_) | ArrowDataType::List(_) | ArrowDataType::Map(_, _)
            ) {
                continue;
            }
            let fixed = matches!(arrow.data_type(), ArrowDataType::FixedSizeBinary(_));
            let ty = &field.data_type;
            let (p, shared_prefix) = measure(
                buffered_batches,
                rows,
                idx,
                field,
                fixed && *ty == DataType::Utf8,
            )?;
            let bytes = (p.avg_row_bytes.ceil() as u64).max(1);
            total += bytes;
            widest = widest.max(bytes);
            let sorted = p.is_sorted_asc || p.is_sorted_desc;
            if work >= 64 * 1024
                && self
                    .config
                    .column_encodings
                    .get(&field.name)
                    .is_none_or(auto)
                && p.ndv_ratio > 0.45
                && p.avg_run_length < 1.5
            {
                column.dictionary_enabled = false;
                column.dictionary_page_size_limit = 0;
                let encoding = if sorted
                    && (ty.is_integer()
                        || matches!(ty, DataType::Date32 | DataType::TimestampMicros))
                {
                    Encoding::DELTA_BINARY_PACKED
                } else if !fast && ty.is_float() {
                    Encoding::BYTE_STREAM_SPLIT
                } else if !fast && !fixed && matches!(ty, DataType::Utf8 | DataType::Binary) {
                    if sorted || shared_prefix {
                        Encoding::DELTA_BYTE_ARRAY
                    } else {
                        Encoding::DELTA_LENGTH_BYTE_ARRAY
                    }
                } else {
                    Encoding::PLAIN
                };
                column.encoding = encoding.to_string();
                column.fallback_encoding.clone_from(&column.encoding);
                column.reason.push_str("; dict=off(high NDV)");
            }
            if !emergency
                && self
                    .config
                    .column_compressions
                    .get(&field.name)
                    .or(self.config.compression_override.as_ref())
                    .is_none_or(auto)
                && p.probe_uncompressed_bytes >= 1024
            {
                if p.zstd1_ratio < 1.08 {
                    column.compression = "UNCOMPRESSED".into();
                } else if self.config.profile == EncoderProfile::Balanced && p.zstd1_ratio < 1.35 {
                    column.compression = "ZSTD(1)".into();
                }
            }
            let id = arrow
                .metadata()
                .get("PARQUET:field_id")
                .and_then(|id| id.parse::<i32>().ok());
            if !fast
                && !emergency
                && !sorted
                && p.ndv_ratio >= 0.45
                && !matches!(id, Some(ROW_ID | LAST_UPDATED_SEQUENCE))
                && (ty.is_integer() || matches!(ty, DataType::Utf8 | DataType::Binary))
            {
                blooms.push(ColumnPath::from(field.name.clone()));
            }
            self.profiles.push(p);
        }
        if total > 0 && (!emergency || rows >= 64) {
            self.plan.chosen_row_group_rows = group_rows(&self.config, total, widest);
            self.plan.estimated_row_group_bytes =
                total.saturating_mul(self.plan.chosen_row_group_rows as u64);
        }
        let mut builder = parquet::file::properties::WriterPropertiesBuilder::from(
            self.plan.to_writer_properties()?,
        );
        if !self.sorting_columns.is_empty() {
            builder = builder.set_sorting_columns(Some(std::mem::take(&mut self.sorting_columns)));
        }
        if let Some(columns) = self.partition_columns.take() {
            builder = builder.set_key_value_metadata(Some(vec![KeyValue::new(
                crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                columns,
            )]));
        }
        if emergency {
            builder = builder
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .set_offset_index_disabled(true)
                .set_write_batch_size(64);
        } else if self.config.row_group_rows_override.is_none() {
            builder = builder.set_max_row_group_bytes(Some(
                usize::try_from(self.config.target_row_group_bytes)
                    .unwrap_or(usize::MAX)
                    .max(1),
            ));
        }
        // At 5% FPP allow two bytes per key, including bitset rounding.
        let budget = self.bounded_work_bytes.map_or(8 << 20, |n| n / 16);
        let ndv = self.plan.chosen_row_group_rows.min(budget / width / 2);
        if ndv >= 64 {
            for path in blooms {
                builder = builder.set_column_bloom_filter_max_ndv(path, ndv as u64);
            }
        }
        Ok(builder.build())
    }

    fn initialize_writer(&mut self) -> exn::Result<(), IoError> {
        let WriterState::Buffering {
            target, batches, ..
        } = std::mem::replace(&mut self.state, WriterState::Failed)
        else {
            unreachable!("initialize_writer called outside Buffering state");
        };
        let props = self.properties_for(&batches)?;
        let path = target.path().map(Path::to_path_buf);
        let writer = Box::new(self.open_writer(target, props)?);
        self.state = WriterState::Serial { writer, path };
        for batch in batches {
            let bytes = estimate_batch_bytes(&batch);
            self.write_compact(&batch, bytes)?;
        }
        Ok(())
    }

    fn open_writer(
        &self,
        target: AdaptiveTarget,
        props: WriterProperties,
    ) -> exn::Result<ActiveAdaptiveArrowWriter, IoError> {
        let mut options = ArrowWriterOptions::new()
            .with_properties(props)
            .with_skip_arrow_metadata(true);
        if let Some(schema) = annotated_schema(&self.arrow_schema)? {
            options = options.with_parquet_schema(schema);
        }
        Ok(match target {
            AdaptiveTarget::Remote(upload) => ActiveAdaptiveArrowWriter::Remote(
                CrcWriter::try_new_with_options(upload, self.arrow_schema.clone(), options)
                    .map_err(crate::parquet_writer::write_error)?,
            ),
            AdaptiveTarget::File {
                path,
                exclusive_create,
            } => {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        IoError::internal(format!("Failed to create dir {}: {e}", parent.display()))
                    })?;
                }
                let file = AdmittedFile::create_with(&path, exclusive_create)
                    .map_err(|e| crate::local_access_error(&path, e))?;
                let w =
                    CrcWriter::try_new_with_options(file, Arc::clone(&self.arrow_schema), options)
                        .map_err(|e| {
                            crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                                IoError::internal(format!("ArrowWriter init error: {e}"))
                            })
                        })?;
                ActiveAdaptiveArrowWriter::File(w)
            }
            AdaptiveTarget::Memory => {
                let w = CrcWriter::try_new_with_options(
                    Vec::new(),
                    Arc::clone(&self.arrow_schema),
                    options,
                )
                .map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::internal(format!("ArrowWriter init error: {e}"))
                    })
                })?;
                ActiveAdaptiveArrowWriter::Memory(w)
            }
        })
    }

    fn build_summary(&mut self, path: PathBuf, bytes_written: u64) -> ParquetFileWriteSummary {
        let elapsed_secs = self.start_instant.elapsed().as_secs_f64();
        let encode_time_ms = elapsed_secs * 1_000.0;
        let compression_ratio = if bytes_written == 0 || self.total_uncomp_est_bytes == 0 {
            1.0
        } else {
            self.total_uncomp_est_bytes as f64 / bytes_written as f64
        };
        let throughput_mb_s = if elapsed_secs > 0.0 {
            (bytes_written as f64 / (1024.0 * 1024.0)) / elapsed_secs
        } else {
            0.0
        };

        let plan = &mut self.plan;
        let encode_report = ParquetEncodeReport {
            profile: plan.profile,
            chosen_row_group_rows: plan.chosen_row_group_rows,
            sample_rows_analyzed: self.profiles.first().map_or(0, |p| p.sample_rows),
            rows_written: self.total_rows,
            uncompressed_estimate_bytes: self.total_uncomp_est_bytes,
            bytes_written,
            compression_ratio,
            encode_time_ms,
            throughput_mb_s,
            columns: std::mem::take(&mut plan.columns),
            column_profiles: std::mem::take(&mut self.profiles),
        };

        ParquetFileWriteSummary {
            path,
            rows_written: self.total_rows,
            bytes_written,
            encode_report,
        }
    }

    pub fn finish(mut self) -> exn::Result<ParquetFileWriteSummary, IoError> {
        match &self.state {
            WriterState::Failed => {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Cannot finish an adaptive Parquet writer after a write failure",
                )));
            }
            WriterState::Buffering {
                target: AdaptiveTarget::Remote(_),
                ..
            } => return self.finish_remote().map(|(_, summary, _)| summary),
            WriterState::Serial { writer, .. }
                if matches!(**writer, ActiveAdaptiveArrowWriter::Remote(_)) =>
            {
                return self.finish_remote().map(|(_, summary, _)| summary);
            }
            WriterState::Parallel { groups, .. } if groups.is_remote() => {
                return self.finish_remote().map(|(_, summary, _)| summary);
            }
            WriterState::Parallel { .. } => {
                let path = self.path().to_owned();
                let output = self.finish_parallel()?;
                let bytes = match output {
                    parallel::Output::File(file) => file
                        .metadata()
                        .map_err(|e| {
                            IoError::transport(format!("Cannot stat Parquet output: {e}"))
                        })?
                        .len(),
                    parallel::Output::Memory(data) => data.len() as u64,
                    parallel::Output::Remote(_) => unreachable!("remote uploads handled above"),
                };
                return Ok(self.build_summary(path, bytes));
            }
            WriterState::Buffering { .. } => {
                self.initialize_writer()?;
            }
            WriterState::Serial { .. } => {}
        }
        let WriterState::Serial { writer, path } =
            std::mem::replace(&mut self.state, WriterState::Failed)
        else {
            unreachable!("writer initialized");
        };
        let (path, bytes_written) = match *writer {
            ActiveAdaptiveArrowWriter::File(w) => {
                let path = path.expect("file writer carries path");
                w.into_inner().map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
                    })
                })?;
                let bytes_written = std::fs::metadata(&path)
                    .map_err(|e| {
                        IoError::data_corruption(format!(
                            "Failed to stat written parquet {}: {e}",
                            path.display()
                        ))
                    })?
                    .len();
                (path, bytes_written)
            }
            ActiveAdaptiveArrowWriter::Memory(w) => {
                let buf = w.into_inner().map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
                    })
                })?;
                (PathBuf::new(), buf.len() as u64)
            }
            ActiveAdaptiveArrowWriter::Remote(_) => unreachable!("remote uploads handled above"),
        };
        Ok(self.build_summary(path, bytes_written))
    }

    /// Finalizes an in-memory adaptive Parquet writer and returns the encoded Parquet bytes
    /// alongside its `ParquetFileWriteSummary` with zero local filesystem I/O.
    pub fn finish_to_vec(mut self) -> exn::Result<(Vec<u8>, ParquetFileWriteSummary), IoError> {
        match &self.state {
            WriterState::Failed => {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Cannot finish an adaptive Parquet writer after a write failure",
                )));
            }
            WriterState::Buffering {
                target: AdaptiveTarget::Memory,
                ..
            } => {
                self.initialize_writer()?;
            }
            WriterState::Serial { writer, .. }
                if matches!(**writer, ActiveAdaptiveArrowWriter::Memory(_)) => {}
            WriterState::Parallel { groups, .. } if groups.is_memory() => {
                let parallel::Output::Memory(data) = self.finish_parallel()? else {
                    unreachable!("memory target checked")
                };
                let summary = self.build_summary(PathBuf::new(), data.len() as u64);
                return Ok((data, summary));
            }
            _ => {
                return Err(exn::Exn::new(IoError::internal(
                    "finish_to_vec requires AdaptiveParquetWriter::new_in_memory",
                )));
            }
        }
        let WriterState::Serial { writer, .. } =
            std::mem::replace(&mut self.state, WriterState::Failed)
        else {
            unreachable!("memory target always uses memory ArrowWriter");
        };
        let ActiveAdaptiveArrowWriter::Memory(w) = *writer else {
            unreachable!("memory target always uses memory ArrowWriter");
        };
        let buf = w.into_inner().map_err(|e| {
            crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
            })
        })?;
        let bytes_written = buf.len() as u64;
        let summary = self.build_summary(PathBuf::new(), bytes_written);
        Ok((buf, summary))
    }
}

/// Convenience helper: writes a slice of `RowVector` batches to a single Parquet file using
/// the adaptive encoder and returns the full `ParquetFileWriteSummary`.
pub fn write_adaptive_parquet_file(
    path: impl AsRef<Path>,
    schema: &Schema,
    batches: &[RowVector],
    config: AdaptiveEncoderConfig,
) -> exn::Result<ParquetFileWriteSummary, IoError> {
    let mut writer = AdaptiveParquetWriter::new(path, schema, config)?;
    for b in batches {
        writer.write_batch(b)?;
    }
    writer.finish()
}

fn estimate_batch_bytes(batch: &RowVector) -> usize {
    batch.decoded_bytes()
}
