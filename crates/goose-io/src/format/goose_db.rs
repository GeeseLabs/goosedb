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

//! Self-describing, strictly immutable single-table `.goose` columnar files (`FILE_VERSION = 1`).

pub use crate::goose_db::codec::decode::SharedDict;
pub use crate::goose_db::codec::decode::decode_dict_vector;
pub use crate::goose_db::codec::decode::decode_dict_vector_with_fsst;
pub(crate) mod codec;
pub mod nested;
pub(crate) mod root;
pub mod scan;
pub mod write;

pub(crate) mod catalog {
    pub(crate) use goose_format::catalog::*;

    pub(crate) use crate::goose_db::codec::schema::ColumnViewStatsExt;
    pub(crate) use crate::goose_db::codec::schema::summarize_columns;
}

pub(crate) mod fsst {
    pub(crate) use goose_format::fsst::*;
}

pub(crate) mod paged {
    pub(crate) use goose_format::paged::*;

    pub(crate) use crate::goose_db::codec::decode::ColumnDecodeContext;
    pub(crate) use crate::goose_db::codec::decode::DecodedPageOffsetsExt;
    pub(crate) use crate::goose_db::codec::decode::PageDecodeScratch;
    pub(crate) use crate::goose_db::codec::decode::SharedDict;
    pub(crate) use crate::goose_db::codec::decode::decode_dict_sub_column_page;
    pub(crate) use crate::goose_db::codec::decode::decode_dict_vector_with_fsst;
    pub(crate) use crate::goose_db::codec::decode::decode_null_header_is_valid;
    pub(crate) use crate::goose_db::codec::decode::decode_page;
    pub(crate) use crate::goose_db::codec::decode::decode_page_selected;
    pub(crate) use crate::goose_db::codec::decode::decode_plain_bytes_owned;
    pub(crate) use crate::goose_db::codec::decode::decode_sub_block_raw;
    pub(crate) use crate::goose_db::codec::decode::decode_sub_blocks;
    pub(crate) use crate::goose_db::codec::predicates::PagePredicates;
    pub(crate) use crate::goose_db::codec::predicates::empty_string_pruned_by_length_range;
    pub(crate) use crate::goose_db::codec::predicates::eval_dict_sub_column_predicates;
    pub(crate) use crate::goose_db::codec::predicates::eval_page_predicates;
    pub(crate) use crate::goose_db::codec::predicates::length_range_pruned_by_predicates;
    pub(crate) use crate::goose_db::codec::predicates::page_pruned_by_length_predicates;
    pub(crate) use crate::goose_db::codec::predicates::page_pruned_by_predicates;
    pub(crate) use crate::goose_db::codec::predicates::precompute_dict_pred_mask;
    pub(crate) use crate::goose_db::codec::predicates::predicates_supported_by_offsets;
    pub(crate) use crate::goose_db::codec::schema::PagedColumnMetaExt;
}

pub(crate) mod skip_index {
    pub(crate) use goose_format::skip_index::*;

    pub(crate) use crate::goose_db::codec::predicates::bloom_can_prune;
    pub(crate) use crate::goose_db::codec::predicates::bloom_excludes;
    pub(crate) use crate::goose_db::codec::predicates::predicates_reject_nulls;
}

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Bytes;
use catalog::ColumnViewStatsExt as _;
use exn::Result;
pub(crate) use goose_format::file::FILE_TRAILER_BYTES;
pub(crate) use goose_format::file::MIN_FILE_BYTES;
pub(crate) use goose_format::schema;
pub(crate) use goose_format::stripe;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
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
pub use scan::open_goose_morsel_cursor_with_driver;
pub use scan::prefetch_goose_morsel;
pub use scan::read_goose_morsel_streaming_with_driver;
pub use write::GooseColumnWriteOptions;
pub use write::GooseFileWriter;
pub use write::GooseFragment;
pub use write::GooseSortKey;
pub use write::GooseWriteOptions;
pub use write::GooseWriteSummary;
pub use write::empty_goose_file_bytes;
pub use write::write_goose_file;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::decoded_cache::Key;
pub(crate) use crate::goose_db::codec::schema::GooseFileView;
use crate::local_path_from_location;
use crate::object_store::ObjectStore;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;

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
pub use crate::has_native_extension;
pub use crate::is_goose_location;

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

/// An opened, immutable single-table `.goose` columnar file (`FILE_VERSION = 1`).
#[derive(Clone)]
pub struct GooseFile {
    location: String,
    reader: LocationReader,
    credentials: StorageCredentials,
    view: Arc<GooseFileView>,
}

impl GooseFile {
    /// Opens an existing local or remote `.goose` file and validates its footer.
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
        let cache = Arc::clone(crate::object_store::default_io().decoded.goose_views());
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

    /// Opens an existing `.goose` file backed by an explicit [`ObjectStore`].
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

    /// Opens a remote `.goose` file whose length is already known (e.g., from an Iceberg
    /// manifest), optionally reusing a prefetched tail from [`Self::remote_tail_range`].
    pub fn open_remote_with_len(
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
    pub fn remote_tail_range(len: u64) -> (u64, usize) {
        remote_tail_range(len)
    }

    /// Writes `batches` into a single immutable local `.goose` file.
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

    /// Format version recorded in this file's trailer (`1`).
    pub fn format_version(&self) -> u16 {
        self.view.trailer.version
    }

    /// Fetches ascending `row_ids` for projected column indices `cols` using 4 KiB-coalesced
    /// sub-page range reads (`PageCodec::None`) with transparent full-page fallback.
    pub fn fetch_rows(&self, row_ids: &[u64], cols: &[usize]) -> Result<RowVector, IoError> {
        let (batch, _) = self.fetch_rows_with_bytes(row_ids, cols)?;
        Ok(batch)
    }

    /// Like [`Self::fetch_rows`], additionally returning the total physical bytes read.
    pub fn fetch_rows_with_bytes(
        &self,
        row_ids: &[u64],
        cols: &[usize],
    ) -> Result<(RowVector, u64), IoError> {
        scan::fetch_rows::fetch_rows_with_stats(
            &self.reader,
            &self.location,
            &self.view,
            row_ids,
            cols,
        )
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
        GooseWriteOptions::from_format_options(&self.view.options)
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
            host: crate::object_store::default_host(),
            name: name.into(),
            keys: vec![self.location.clone()],
            files: vec![opened],
            pre_pruned: 0,
            schema: self.view.ir_schema.as_ref().clone(),
            total_rows: self.view.total_rows,
            total_storage_bytes: self.view.total_storage_bytes,
            column_summaries: self.view.column_summaries.clone(),
            write_options: GooseWriteOptions::from_format_options(&self.view.options),
            scan_options: ObjectStoreScanOptions::default(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        }
    }
}

pub(crate) type ColumnSummaries = Vec<(u32, u64, goose_function::stats::ColumnStats)>;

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
    pub fn field_ids(&self) -> Result<Vec<u32>, IoError> {
        Ok(self.single_file()?.file.field_ids())
    }

    /// Whether the writer assigned external field IDs (such as Apache Iceberg field IDs).
    pub fn has_assigned_field_ids(&self) -> Result<bool, IoError> {
        Ok(self.single_file()?.file.has_assigned_field_ids())
    }

    /// Total row count across all files in this source.
    pub fn total_rows(&self) -> Result<u64, IoError> {
        Ok(self.total_rows)
    }

    /// File-level column statistics; see `catalog::summarize_columns`.
    pub fn column_summaries(&self) -> Result<ColumnSummaries, IoError> {
        let f = self.single_file()?;
        Ok(catalog::summarize_columns(
            &f.file.schema,
            &f.file.column_summaries,
        ))
    }

    /// `(stripe_id, num_rows)` of each stripe in row order for a single `.goose` file.
    pub fn stripe_rows(&self) -> Result<Vec<(u64, u64)>, IoError> {
        let f = self.single_file()?;
        (0..f.file.num_stripes())
            .map(|i| {
                let sv = f.file.stripe(i)?;
                Ok((sv.stripe_id(), sv.num_rows()))
            })
            .collect()
    }

    /// Zone-map statistics of each column in stripe `stripe_idx`, when recorded.
    pub fn stripe_column_stats(
        &self,
        stripe_idx: usize,
    ) -> Result<Vec<Option<goose_function::stats::ColumnStats>>, IoError> {
        let f = self.single_file()?;
        let sv = f.file.stripe(stripe_idx)?;
        Ok(self
            .schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, field)| {
                (c < sv.num_columns())
                    .then(|| sv.column(c).ok()?.stats(&field.data_type).ok())
                    .flatten()
            })
            .collect())
    }
}

impl GooseFile {
    pub fn from_bytes(key: String, data: bytes::Bytes) -> exn::Result<Self, IoError> {
        let store = crate::object_store::memory::MemoryBytesStore {
            key: key.clone(),
            data,
            local_replay: false,
        };
        Self::open_with_store(&key, Arc::new(store))
    }
}
