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

//! Single-table immutable `.goose` v3 writers and write-option conversions.

use std::collections::BTreeMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::Cursor;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use exn::Result;
pub use goose_format::catalog::ColumnWriteOptions as GooseColumnWriteOptions;
use goose_format::catalog::WriteOptions as FormatWriteOptions;
use goose_format::stripe::StripeOptions;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::adaptive_encoder::EncoderProfile;
use crate::goose_db::ColumnSummaries;
use crate::goose_db::catalog;
use crate::goose_db::catalog::summarize_columns;
use crate::goose_db::codec::encode::GooseFileWriter as FormatFileWriter;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::format_profile_from_ir;
use crate::goose_db::codec::schema::goose_schema_from_ir;
use crate::goose_db::codec::schema::ir_profile_from_format;
use crate::goose_db::io_error;
use crate::sink::SinkWriteMode;
use crate::sink::new_run_id;

/// Engine-level write options for `.goose` files, bridging `goose_ir::SinkOptions` and
/// `goose_ir::ParquetEncoderProfile` (`EncoderProfile`) to standalone `goose_format::WriteOptions`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GooseWriteOptions {
    pub profile: EncoderProfile,
    pub column_options: BTreeMap<String, GooseColumnWriteOptions>,
    pub compression: Option<String>,
    pub target_stripe_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub stripe_rows: Option<usize>,
    pub page_rows: Option<usize>,
}

impl GooseWriteOptions {
    pub fn from_sink_options(options: &SinkOptions) -> Self {
        Self {
            profile: options.profile,
            column_options: options
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        GooseColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: options.compression.clone(),
            target_stripe_bytes: options.target_row_group_bytes,
            target_column_chunk_bytes: options.target_column_chunk_bytes,
            stripe_rows: options.row_group_rows,
            page_rows: options.page_rows,
        }
    }

    pub fn to_sink_options(&self) -> SinkOptions {
        SinkOptions {
            profile: self.profile,
            column_options: self
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        goose_ir::ColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: self.compression.clone(),
            target_row_group_bytes: self.target_stripe_bytes,
            target_column_chunk_bytes: self.target_column_chunk_bytes,
            row_group_rows: self.stripe_rows,
            page_rows: self.page_rows,
            ..SinkOptions::default()
        }
    }

    pub fn to_format_options(&self) -> FormatWriteOptions {
        FormatWriteOptions {
            profile: format_profile_from_ir(self.profile),
            column_options: self.column_options.clone(),
            compression: self.compression.clone(),
            target_stripe_bytes: self.target_stripe_bytes,
            target_column_chunk_bytes: self.target_column_chunk_bytes,
            stripe_rows: self.stripe_rows,
            page_rows: self.page_rows,
        }
    }

    pub fn from_format_options(options: &FormatWriteOptions) -> Self {
        Self {
            profile: ir_profile_from_format(options.profile),
            column_options: options.column_options.clone(),
            compression: options.compression.clone(),
            target_stripe_bytes: options.target_stripe_bytes,
            target_column_chunk_bytes: options.target_column_chunk_bytes,
            stripe_rows: options.stripe_rows,
            page_rows: options.page_rows,
        }
    }

    /// Validates these write options against `schema` without producing internal stripe options.
    pub fn validate(&self, schema: &Schema) -> Result<(), IoError> {
        self.prepare(schema).map(|_| ())
    }

    /// Validates these write options against `schema`.
    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        self.validate(schema)
    }

    pub fn prepare(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        let format_schema = goose_schema_from_ir(schema);
        self.to_format_options().prepare(&format_schema).into_io()
    }
}

pub(crate) mod write_options_serde {
    #[derive(Default, serde::Serialize, serde::Deserialize)]
    #[serde(default)]
    struct WireColumnWriteOptions {
        #[serde(skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    }

    #[derive(Default, serde::Serialize, serde::Deserialize)]
    #[serde(default)]
    struct WireWriteOptions {
        #[serde(with = "crate::adaptive_encoder::encoder_profile_serde")]
        profile: crate::adaptive_encoder::EncoderProfile,
        #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
        column_options: std::collections::BTreeMap<String, WireColumnWriteOptions>,
        compression: Option<String>,
        target_stripe_bytes: Option<u64>,
        target_column_chunk_bytes: Option<u64>,
        stripe_rows: Option<usize>,
        page_rows: Option<usize>,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<crate::goose_db::GooseWriteOptions>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(opts) => serde::Serialize::serialize(
                &WireWriteOptions {
                    profile: opts.profile,
                    column_options: opts
                        .column_options
                        .iter()
                        .map(|(k, v)| {
                            (
                                k.clone(),
                                WireColumnWriteOptions {
                                    encoding: v.encoding.clone(),
                                    compression: v.compression.clone(),
                                },
                            )
                        })
                        .collect(),
                    compression: opts.compression.clone(),
                    target_stripe_bytes: opts.target_stripe_bytes,
                    target_column_chunk_bytes: opts.target_column_chunk_bytes,
                    stripe_rows: opts.stripe_rows,
                    page_rows: opts.page_rows,
                },
                serializer,
            ),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<crate::goose_db::GooseWriteOptions>, D::Error> {
        <Option<WireWriteOptions> as serde::Deserialize>::deserialize(deserializer).map(|opt| {
            opt.map(|wire| crate::goose_db::GooseWriteOptions {
                profile: wire.profile,
                column_options: wire
                    .column_options
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            k,
                            crate::goose_db::GooseColumnWriteOptions {
                                encoding: v.encoding,
                                compression: v.compression,
                            },
                        )
                    })
                    .collect(),
                compression: wire.compression,
                target_stripe_bytes: wire.target_stripe_bytes,
                target_column_chunk_bytes: wire.target_column_chunk_bytes,
                stripe_rows: wire.stripe_rows,
                page_rows: wire.page_rows,
            })
        })
    }
}

/// Table-level sort / clustering key specification by column name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GooseSortKey {
    pub column: String,
    pub descending: bool,
    pub nulls_first: bool,
}

impl GooseSortKey {
    /// Ascending sort key (`NULLS LAST`).
    pub fn asc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            descending: false,
            nulls_first: false,
        }
    }

    /// Descending sort key (`NULLS LAST`).
    pub fn desc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            descending: true,
            nulls_first: false,
        }
    }
}

/// Summary returned when [`GooseFileWriter::finish`] commits a local `.goose` file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GooseWriteSummary {
    pub rows: u64,
    pub file_bytes: u64,
    pub footer_uncompressed_bytes: u64,
    pub footer_compressed_bytes: u64,
}

fn resolve_sort_keys(
    schema: &Schema,
    sort_keys: &[GooseSortKey],
) -> Result<Vec<catalog::SortKey>, IoError> {
    sort_keys
        .iter()
        .map(|k| {
            let idx = schema
                .fields
                .iter()
                .position(|f| f.name == k.column)
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Unknown Goose sort key column '{}'", k.column))
                })?;
            Ok(catalog::SortKey {
                field_id: (idx + 1) as u32,
                descending: k.descending,
                nulls_first: k.nulls_first,
            })
        })
        .collect()
}

/// Encodes an empty 0-row v3 `.goose` file into an in-memory buffer.
pub(crate) fn empty_goose_file_bytes(
    schema: &Schema,
    options: &GooseWriteOptions,
) -> Result<Vec<u8>, IoError> {
    let writer = FormatFileWriter::new(
        Cursor::new(Vec::new()),
        schema,
        options.clone(),
        Vec::new(),
        BTreeMap::new(),
    )?;
    let (cursor, _) = writer.finish()?;
    Ok(cursor.into_inner())
}

struct TemporaryFile(PathBuf);

impl TemporaryFile {
    fn create(path: &Path) -> Result<(File, Self), IoError> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let staging = path.with_file_name(format!(".goose-tmp-{}.goose", new_run_id()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)
            .map_err(io_error)?;
        Ok((file, Self(staging)))
    }

    fn publish(self, path: &Path, mode: SinkWriteMode) -> Result<(), IoError> {
        let device = crate::local_io::Device::for_parent(path).map_err(io_error)?;
        let _publish = device.acquire(0).map_err(|e| (*e).clone())?;
        if let Ok(meta) = std::fs::symlink_metadata(path)
            && meta.file_type().is_symlink()
        {
            exn::bail!(IoError::access_denied(format!(
                "Refusing to replace symlink '{}' with a Goose file",
                path.display()
            )));
        }
        match mode {
            SinkWriteMode::Overwrite => {
                std::fs::rename(&self.0, path).map_err(io_error)?;
            }
            SinkWriteMode::ErrorIfExists => {
                if path.try_exists().map_err(io_error)? {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Goose file '{}' already exists",
                        path.display()
                    )));
                }
                std::fs::hard_link(&self.0, path).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::AlreadyExists {
                        IoError::cas_conflict(format!(
                            "Goose file '{}' already exists",
                            path.display()
                        ))
                    } else {
                        io_error(e)
                    }
                })?;
                let _ = std::fs::remove_file(&self.0);
            }
            SinkWriteMode::Append => {
                exn::bail!(IoError::invalid_sql(
                    "Cannot APPEND to a single .goose file; use OVERWRITE or a directory target"
                ));
            }
        }
        crate::local_io::sync_parent_dir(path).map_err(io_error)?;
        Ok(())
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Streaming writer for an immutable local single-table `.goose` v3 file.
///
/// Rows stream into a temporary sibling file and are published atomically on
/// [`GooseFileWriter::finish`]. Dropping the writer before `finish` cleans up the temporary file
/// without touching any existing destination file.
pub struct GooseFileWriter {
    inner: FormatFileWriter<crate::local_io::AdmittedFile>,
    path: PathBuf,
    mode: SinkWriteMode,
    staging: TemporaryFile,
}

impl GooseFileWriter {
    /// Creates a new local `.goose` writer that atomically replaces `path` on [`Self::finish`].
    pub fn create(
        path: impl AsRef<Path>,
        schema: &Schema,
        options: GooseWriteOptions,
    ) -> Result<Self, IoError> {
        Self::create_with_options(path, schema, options, &[], SinkWriteMode::Overwrite)
    }

    /// Creates a new local `.goose` writer bound to `io` that atomically replaces `path` on
    /// [`Self::finish`].
    pub fn create_in(
        io: &crate::IoGlobalContext,
        path: impl AsRef<Path>,
        schema: &Schema,
        options: GooseWriteOptions,
    ) -> Result<Self, IoError> {
        Self::create_with_options_in(io, path, schema, options, &[], SinkWriteMode::Overwrite)
    }

    /// Creates a new local `.goose` writer with explicit sort keys and publication mode.
    pub fn create_with_options(
        path: impl AsRef<Path>,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: &[GooseSortKey],
        mode: SinkWriteMode,
    ) -> Result<Self, IoError> {
        Self::create_with_options_in(
            &crate::object_store::ambient_io(),
            path,
            schema,
            options,
            sort_keys,
            mode,
        )
    }

    /// Creates a new local `.goose` writer bound to `io` with explicit sort keys and publication
    /// mode.
    pub fn create_with_options_in(
        io: &crate::IoGlobalContext,
        path: impl AsRef<Path>,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: &[GooseSortKey],
        mode: SinkWriteMode,
    ) -> Result<Self, IoError> {
        if mode == SinkWriteMode::Append {
            exn::bail!(IoError::invalid_sql(
                "Cannot APPEND to a single .goose file; use OVERWRITE or a directory target"
            ));
        }
        let path = path.as_ref().to_path_buf();
        if mode == SinkWriteMode::ErrorIfExists && path.try_exists().map_err(io_error)? {
            exn::bail!(IoError::cas_conflict(format!(
                "Goose file '{}' already exists",
                path.display()
            )));
        }
        let resolved_sort_keys = resolve_sort_keys(schema, sort_keys)?;
        let (file, staging) = TemporaryFile::create(&path)?;
        let admitted = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
        let parallelism = io.available_parallelism();
        let active_threads = io.stripe_encode_threads();
        let inner = FormatFileWriter::new(
            admitted,
            schema,
            options,
            resolved_sort_keys,
            BTreeMap::new(),
        )?
        .with_parallelism(parallelism, Some(active_threads));
        Ok(Self {
            inner,
            path,
            mode,
            staging,
        })
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.inner.write_batch(batch)
    }

    pub fn flush_stripe(&mut self) -> Result<(), IoError> {
        self.inner.flush_stripe()
    }

    pub fn finish(self) -> Result<GooseWriteSummary, IoError> {
        let (mut admitted, receipt) = self.inner.finish()?;
        admitted.with_device(0, |raw| raw.sync_all().map_err(io_error))?;
        drop(admitted);
        self.staging.publish(&self.path, self.mode)?;
        crate::caching::invalidate_process_cache_version(&self.path.to_string_lossy());
        Ok(GooseWriteSummary {
            rows: receipt.rows,
            file_bytes: receipt.file_bytes,
            footer_uncompressed_bytes: receipt.footer_uncompressed_bytes,
            footer_compressed_bytes: receipt.footer_compressed_bytes,
        })
    }
}

/// Writes `batches` into a single immutable local `.goose` v3 file.
pub fn write_goose_file(
    path: impl AsRef<Path>,
    schema: &Schema,
    batches: &[RowVector],
    options: GooseWriteOptions,
    sort_keys: &[GooseSortKey],
    mode: SinkWriteMode,
) -> Result<GooseWriteSummary, IoError> {
    let mut writer = GooseFileWriter::create_with_options(path, schema, options, sort_keys, mode)?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}

/// Streaming single-table `.goose` v3 writer over an arbitrary `Write` sink (used by
/// dataset sinks, remote object-store sinks, and Iceberg `.goose` DataFile writers).
pub struct GooseFragment<W> {
    inner: FormatFileWriter<W>,
}

impl<W> GooseFragment<W> {
    pub fn pending_bytes(&self) -> usize {
        self.inner.pending_bytes()
    }

    pub fn stripe_count(&self) -> usize {
        self.inner.stripe_count()
    }

    pub fn output(&self) -> &W {
        self.inner.output()
    }
}

impl<W: Write> GooseFragment<W> {
    #[cfg(feature = "test-utils")]
    pub fn new(out: W, schema: &Schema, options: &GooseWriteOptions) -> Result<Self, IoError> {
        Self::new_in(&crate::object_store::ambient_io(), out, schema, options)
    }

    pub fn new_in(
        io: &crate::IoGlobalContext,
        out: W,
        schema: &Schema,
        options: &GooseWriteOptions,
    ) -> Result<Self, IoError> {
        let parallelism = io.available_parallelism();
        let active_threads = io.stripe_encode_threads();
        let inner = FormatFileWriter::new_stream(
            out,
            schema,
            options.clone(),
            Vec::new(),
            BTreeMap::new(),
        )?
        .with_parallelism(parallelism, Some(active_threads));
        Ok(Self { inner })
    }

    /// Starts a `.goose` file whose columns carry caller-assigned field IDs (such as Apache
    /// Iceberg field IDs) so readers can resolve renamed and reordered columns by ID.
    pub fn new_with_field_ids(
        out: W,
        schema: &Schema,
        options: &GooseWriteOptions,
        field_ids: &[i32],
    ) -> Result<Self, IoError> {
        Self::new_with_field_ids_in(
            &crate::object_store::ambient_io(),
            out,
            schema,
            options,
            field_ids,
        )
    }

    /// Starts a `.goose` file bound to `io` whose columns carry caller-assigned field IDs.
    pub fn new_with_field_ids_in(
        io: &crate::IoGlobalContext,
        out: W,
        schema: &Schema,
        options: &GooseWriteOptions,
        field_ids: &[i32],
    ) -> Result<Self, IoError> {
        let parallelism = io.available_parallelism();
        let active_threads = io.stripe_encode_threads();
        let inner = FormatFileWriter::new_stream(
            out,
            schema,
            options.clone(),
            Vec::new(),
            BTreeMap::new(),
        )?
        .with_parallelism(parallelism, Some(active_threads))
        .with_assigned_field_ids(field_ids)?;
        Ok(Self { inner })
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.inner.write_batch(batch)
    }

    pub fn flush_stripe(&mut self) -> Result<(), IoError> {
        self.inner.flush_stripe()
    }

    pub fn estimated_bytes_written(&mut self) -> u64 {
        self.inner.estimated_bytes_written()
    }

    pub fn finish(self) -> Result<(W, u64, u64), IoError> {
        let (out, rows, len, _) = self.finish_with_columns()?;
        Ok((out, rows, len))
    }

    /// Finalizes the `.goose` file and returns `(out, rows, file_bytes, column_summaries)`
    /// directly from the footer summaries it wrote, requiring no post-write readback.
    pub fn finish_with_columns(self) -> Result<(W, u64, u64, ColumnSummaries), IoError> {
        let (out, receipt) = self.inner.finish()?;
        let columns = summarize_columns(&receipt.schema, &receipt.column_summaries);
        Ok((out, receipt.rows, receipt.file_bytes, columns))
    }
}
