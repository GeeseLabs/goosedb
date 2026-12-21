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

//! Self-describing, strictly immutable single-table `.goose` v3 columnar files.

pub(crate) mod root;
pub(crate) mod scan;
pub(crate) mod write;

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Bytes;
use exn::Result;
pub(super) use goose_format::catalog;
pub(super) use goose_format::file::FILE_TRAILER_BYTES;
pub(super) use goose_format::file::GooseFileView;
pub(super) use goose_format::file::MIN_FILE_BYTES;
pub(super) use goose_format::fsst;
pub(super) use goose_format::paged;
pub(super) use goose_format::schema;
pub(super) use goose_format::skip_index;
pub(super) use goose_format::stripe;
use goose_ir::Schema;
use goose_vector::RowVector;
use root::LocationReader;
use root::read_remote_file_view_with_len;
use root::remote_file_view_from_tail;
use root::remote_tail_range;
use scan::GooseOpenedFile;
use scan::GooseScanCounters;
pub use scan::GooseScanMetrics;
pub(crate) use scan::GooseStageScan;
pub use scan::GooseTableSource;
pub(crate) use scan::open_goose_morsel_cursor_with_driver;
pub(crate) use scan::prefetch_goose_morsel;
pub(crate) use scan::read_goose_morsel_streaming_with_driver;
pub use write::GooseColumnWriteOptions;
pub use write::GooseFileWriter;
pub(crate) use write::GooseFragment;
pub use write::GooseSortKey;
pub use write::GooseWriteOptions;
pub use write::GooseWriteSummary;
pub(crate) use write::empty_goose_file_bytes;
pub use write::write_goose_file;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::decoded_cache::Cache;
use crate::decoded_cache::Key;
use crate::local_path_from_location;
use crate::object_store::ObjectStore;
use crate::prefetch::ObjectStoreScanOptions;
use crate::sink::SinkWriteMode;

fn io_error(e: io::Error) -> IoError {
    if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return cause.clone();
    }
    match e.kind() {
        io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
        io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
        _ => IoError::transport(format!("Goose file: {e}")),
    }
}

/// Whether a path or object URI names a `.goose` data file.
pub fn is_goose_location(location: &str) -> bool {
    let clean = location.split(['?', '#']).next().unwrap_or(location);
    has_native_extension(clean)
}

pub(crate) fn has_native_extension(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("goose"))
}

/// Identifies an immutable local `.goose` file: its length, identity/mtime version, and 56-byte
/// trailer bytes (guarding against coarse-timestamp in-place corruption in tests).
#[derive(Clone, PartialEq, Eq)]
struct LocalFileState {
    version: (u64, u64),
    trailer: [u8; FILE_TRAILER_BYTES],
}

impl LocalFileState {
    fn read(reader: &LocationReader, len: u64) -> Option<Self> {
        let file = reader.as_local()?;
        let version = file.version().ok()?;
        if version.0 != len || len < MIN_FILE_BYTES {
            return None;
        }
        let mut trailer = [0u8; FILE_TRAILER_BYTES];
        file.read_exact_at(len - FILE_TRAILER_BYTES as u64, &mut trailer)
            .ok()?;
        Some(Self { version, trailer })
    }
}

/// An opened, immutable single-table `.goose` v3 columnar file.
#[derive(Clone)]
pub struct GooseFile {
    location: String,
    reader: LocationReader,
    credentials: StorageCredentials,
    view: Arc<GooseFileView>,
}

impl GooseFile {
    /// Opens an existing local or remote `.goose` v3 file and validates its footer.
    pub fn open_location(location: &str, credentials: StorageCredentials) -> Result<Self, IoError> {
        let (reader, len) = LocationReader::open(location, credentials.clone())?;
        let Some(len) = len else {
            let view = reader.read_file_view(location, None)?;
            return Ok(Self {
                location: location.to_owned(),
                reader,
                credentials,
                view,
            });
        };
        let path = std::fs::canonicalize(local_path_from_location(location)?).map_err(io_error)?;
        let resolved = path.to_string_lossy().into_owned();
        let cache = Cache::<Arc<GooseFileView>>::current();
        let state = LocalFileState::read(&reader, len);
        let key = state
            .as_ref()
            .map(|s| Key::new(&resolved, len, &s.trailer, ("local", s.version)));
        let view = if let Some(hit) = key.and_then(|k| cache.get(k)) {
            hit
        } else {
            let view = reader.read_file_view(&resolved, Some(len))?;
            if let Some(key) = key
                && LocalFileState::read(&reader, len) == state
            {
                cache.insert(
                    key,
                    view.clone(),
                    view.raw_footer_bytes().len().saturating_mul(2),
                );
            }
            view
        };
        Ok(Self {
            location: resolved,
            reader,
            credentials,
            view,
        })
    }

    /// Opens an existing `.goose` v3 file backed by an explicit [`ObjectStore`].
    pub fn open_with_store(location: &str, store: Arc<dyn ObjectStore>) -> Result<Self, IoError> {
        let reader = LocationReader::Remote(store);
        let view = reader.read_file_view(location, None)?;
        Ok(Self {
            location: location.to_owned(),
            reader,
            credentials: StorageCredentials::default(),
            view,
        })
    }

    /// Opens a remote `.goose` v3 file whose length is already known (e.g., from an Iceberg
    /// manifest), optionally reusing a prefetched tail from [`Self::remote_tail_range`].
    pub(crate) fn open_remote_with_len(
        location: &str,
        store: Arc<dyn ObjectStore>,
        len: u64,
        tail: Option<Bytes>,
    ) -> Result<Self, IoError> {
        let view = match tail {
            Some(tail) => remote_file_view_from_tail(&store, location, len, tail)?,
            None => read_remote_file_view_with_len(&store, location, len)?,
        };
        Ok(Self {
            location: location.to_owned(),
            reader: LocationReader::Remote(store),
            credentials: StorageCredentials::default(),
            view,
        })
    }

    /// Tail byte range `[start, start + size)` fetched first on a remote open of a `len`-byte file.
    pub(crate) fn remote_tail_range(len: u64) -> (u64, usize) {
        remote_tail_range(len)
    }

    /// Writes `batches` into a single immutable local `.goose` v3 file.
    pub fn write_batches(
        path: impl AsRef<Path>,
        schema: &Schema,
        batches: &[RowVector],
        options: GooseWriteOptions,
        mode: SinkWriteMode,
    ) -> Result<GooseWriteSummary, IoError> {
        write_goose_file(path, schema, batches, options, &[], mode)
    }

    pub fn location(&self) -> &str {
        &self.location
    }

    pub fn schema(&self) -> &Schema {
        self.view.ir_schema.as_ref()
    }

    pub fn view(&self) -> &Arc<GooseFileView> {
        &self.view
    }

    /// Format version recorded in this file's trailer (`3`).
    pub fn format_version(&self) -> u16 {
        self.view.trailer.version
    }

    pub fn total_rows(&self) -> u64 {
        self.view.total_rows
    }

    pub fn file_bytes(&self) -> u64 {
        self.view.file_len
    }

    pub fn footer_uncompressed_bytes(&self) -> u64 {
        self.view.footer_uncompressed_bytes()
    }

    pub fn footer_compressed_bytes(&self) -> u64 {
        self.view.footer_compressed_bytes()
    }

    pub fn page_index_bytes(&self) -> u64 {
        self.view.page_index_bytes()
    }

    pub fn write_options(&self) -> GooseWriteOptions {
        self.view.options.clone().into()
    }

    /// Returns declared sort keys resolved to column names.
    pub fn sort_keys(&self) -> Vec<GooseSortKey> {
        self.view
            .sort_keys
            .iter()
            .filter_map(|sk| {
                let field = self
                    .view
                    .schema
                    .fields
                    .iter()
                    .find(|f| f.id == sk.field_id)?;
                Some(GooseSortKey {
                    column: field.name.clone(),
                    descending: sk.descending,
                    nulls_first: sk.nulls_first,
                })
            })
            .collect()
    }

    /// Builds a [`GooseTableSource`] scanning this single immutable `.goose` file.
    pub fn open_table(&self, name: impl Into<String>) -> GooseTableSource {
        let col_count = self.view.ir_schema.len();
        let opened = GooseOpenedFile {
            location: self.location.clone(),
            data_end: self.view.trailer.footer_offset,
            file: Arc::clone(&self.view),
            reader: self.reader.clone(),
        };
        GooseTableSource {
            name: name.into(),
            keys: vec![self.location.clone()],
            files: vec![opened],
            pre_pruned: 0,
            schema: self.view.ir_schema.as_ref().clone(),
            total_rows: self.view.total_rows,
            total_storage_bytes: self.view.total_storage_bytes,
            column_summaries: self.view.column_summaries.clone(),
            write_options: self.view.options.clone().into(),
            scan_options: ObjectStoreScanOptions::default(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        }
    }
}

pub(super) fn to_format_predicate(
    value: crate::parquet_decoder::EarlyPredicate,
) -> goose_format::predicate::EarlyPredicate {
    use goose_format::predicate::EarlyPredicate as Output;

    use crate::parquet_decoder::EarlyPredicate as Input;
    match value {
        Input::IsNull => Output::IsNull,
        Input::IsNotNull => Output::IsNotNull,
        Input::Runtime(filter) => Output::Runtime(filter),
        Input::Cmp { op, lit } => Output::Cmp { op, lit },
        Input::Between { low, high } => Output::Between { low, high },
        Input::InSet(values) => Output::InSet(values),
        Input::Like(pattern) => Output::Like(pattern),
        Input::NotLike(pattern) => Output::NotLike(pattern),
    }
}

pub(super) fn to_io_column_stats(stats: goose_format::ColumnStats) -> crate::stats::ColumnStats {
    crate::stats::ColumnStats {
        min: stats.min,
        max: stats.max,
        null_count: stats.null_count,
        nan_count: None,
    }
}

pub(crate) type ColumnSummaries = Vec<(u32, u64, crate::stats::ColumnStats)>;

pub(super) fn to_io_column_summaries(
    summaries: goose_format::catalog::ColumnSummaries,
) -> ColumnSummaries {
    summaries
        .into_iter()
        .map(|(id, bytes, stats)| (id, bytes, to_io_column_stats(stats)))
        .collect()
}

impl GooseTableSource {
    /// Opens a single `.goose` file as a [`GooseTableSource`].
    pub fn open_location(
        name: impl Into<String>,
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        Ok(GooseFile::open_location(location, credentials)?.open_table(name))
    }

    /// Opens one or more `.goose` files (such as a directory or glob dataset) as a single
    /// [`GooseTableSource`], verifying that all files share the same column layout.
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        if locations.is_empty() {
            exn::bail!(IoError::table_not_found(
                "No .goose files matched the requested location"
            ));
        }
        let mut iter = locations.into_iter();
        let first_loc = iter.next().unwrap();
        let first = GooseFile::open_location(&first_loc, credentials.clone())?;
        let mut source = first.open_table(name);
        for loc in iter {
            let next = GooseFile::open_location(&loc, credentials.clone())?;
            if !next.view.ir_schema.same_layout(&source.schema) {
                exn::bail!(IoError::type_mismatch(format!(
                    "Goose dataset file '{}' schema does not match '{}'",
                    loc, source.keys[0]
                )));
            }
            source.total_rows = source
                .total_rows
                .checked_add(next.view.total_rows)
                .ok_or_else(|| IoError::overflow("Goose dataset row count overflow"))?;
            source.total_storage_bytes = source
                .total_storage_bytes
                .saturating_add(next.view.total_storage_bytes);
            for (dst, src) in source
                .column_summaries
                .iter_mut()
                .zip(&next.view.column_summaries)
            {
                dst.merge_from(src);
            }
            source.keys.push(next.location.clone());
            source.files.push(GooseOpenedFile {
                location: next.location,
                data_end: next.view.trailer.footer_offset,
                file: next.view,
                reader: next.reader,
            });
        }
        Ok(source)
    }

    /// File paths / object URIs backing this table source.
    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    fn single_file(&self) -> Result<&GooseOpenedFile, IoError> {
        if self.files.len() != 1 {
            exn::bail!(IoError::internal(
                "Single-file metadata operation called on multi-file GooseTableSource"
            ));
        }
        Ok(&self.files[0])
    }

    /// Field IDs stored for the file's columns, in schema order.
    pub(crate) fn field_ids(&self) -> Result<Vec<u32>, IoError> {
        Ok(self.single_file()?.file.field_ids())
    }

    /// Whether the writer assigned external field IDs (such as Apache Iceberg field IDs).
    pub(crate) fn has_assigned_field_ids(&self) -> Result<bool, IoError> {
        Ok(self.single_file()?.file.has_assigned_field_ids())
    }

    /// Total row count across all files in this source.
    pub(crate) fn total_rows(&self) -> Result<u64, IoError> {
        Ok(self.total_rows)
    }

    /// File-level column statistics; see [`catalog::summarize_columns`].
    pub(crate) fn column_summaries(&self) -> Result<ColumnSummaries, IoError> {
        let f = self.single_file()?;
        Ok(to_io_column_summaries(catalog::summarize_columns(
            &f.file.schema,
            &f.file.column_summaries,
        )))
    }

    /// `(stripe_id, num_rows)` of each stripe in row order for a single `.goose` file.
    pub(crate) fn stripe_rows(&self) -> Result<Vec<(u64, u64)>, IoError> {
        let f = self.single_file()?;
        (0..f.file.num_stripes())
            .map(|i| {
                let sv = f.file.stripe(i)?;
                Ok((sv.stripe_id(), sv.num_rows()))
            })
            .collect()
    }

    /// Zone-map statistics of each column in stripe `stripe_idx`, when recorded.
    pub(crate) fn stripe_column_stats(
        &self,
        stripe_idx: usize,
    ) -> Result<Vec<Option<crate::stats::ColumnStats>>, IoError> {
        let f = self.single_file()?;
        let sv = f.file.stripe(stripe_idx)?;
        Ok(self
            .schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, field)| {
                (c < sv.num_columns())
                    .then(|| {
                        sv.column(c)
                            .ok()?
                            .stats(&field.data_type)
                            .ok()
                            .map(to_io_column_stats)
                    })
                    .flatten()
            })
            .collect())
    }
}
