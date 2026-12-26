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

pub(crate) mod deletes;
pub(crate) mod diff;
pub(crate) mod evolution;
pub(crate) mod goose_file;
mod local_prefetch;
mod morsel;
pub(crate) mod partition;
mod planning;
mod prefetch;
mod statistics;

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use deletes::LazyDeleteCache;
use evolution::FileColumnSource;
use goose_file::GooseDataFile;
use goose_file::GooseFileCache;
use goose_file::IcebergGooseMorsel;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::PartitionTransform as Transform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::source::PlannedFilePruning;
pub use morsel::IcebergAdaptedMorsel;
use morsel::ParquetTail;
use morsel::stream_adapted_iceberg_morsel;
use parking_lot::RwLock;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::Length;
use parquet::file::reader::RowGroupReader;
use parquet::file::reader::SerializedFileReader;
use partition::PartitionPruner;
use serde_json::Value;

use crate::CachedChunkReader;
use crate::CachedObjectReader;
use crate::error::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::local_iceberg_path;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::stored_type::StoredType;
use crate::local_scan::LocalUringDriver;
use crate::object_store::ObjectStore;
use crate::object_store::load_parquet_metadata_and_tail_with_len;
use crate::parquet_reader::page_index::PageIndexCache;
use crate::parquet_reader::parquet_supports_exact_filter;
use crate::parquet_reader::parquet_supports_exact_runtime_filter;
use crate::pread::PreadFile;
use crate::prefetch::ObjectStoreScanOptions;
use crate::runtime_filter::RuntimeFilter;
use crate::stats::ColumnStats;
use crate::stats::can_prune_with_filters;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

struct SurvivingDataEntry<'a> {
    file_key: String,
    tracked: &'a TrackedFile,
    lineage: (Option<i64>, i64),
}

struct PrunedManifestScan<'a> {
    surviving: Vec<SurvivingDataEntry<'a>>,
    legacy_pos_deletes: Vec<TrackedFile>,
    legacy_eq_deletes: Vec<TrackedFile>,
}

struct IcebergOpenContext {
    name: String,
    pub(crate) table_dir: PathBuf,
    metadata: IcebergTableMetadata,
    selector: IcebergSnapshotSelector,
    allowed_keys: Option<HashSet<String>>,
    for_compaction: bool,
    store: Option<Arc<dyn ObjectStore>>,
    storage_credentials: crate::credentials::StorageCredentials,
}

#[derive(Clone)]
pub(crate) enum IcebergParquetReader {
    Local(Arc<SerializedFileReader<PreadFile>>),
    Store(Arc<SerializedFileReader<CachedChunkReader>>),
}

impl IcebergParquetReader {
    pub(super) fn get_row_group(
        &self,
        rg_idx: usize,
    ) -> exn::Result<Box<dyn RowGroupReader + '_>, IoError> {
        match self {
            Self::Local(r) => r.get_row_group(rg_idx),
            Self::Store(r) => r.get_row_group(rg_idx),
        }
        .map_err(|error| crate::object_store::parquet_error_to_io(error).into())
    }
}

pub(crate) mod test_internal {
    use super::*;

    pub struct FileOrigin {
        pub snapshot_id: Option<i64>,
        pub lineage: (Option<i64>, i64),
    }

    pub struct ParsedManifest {
        pub data: Vec<(TrackedFile, FileOrigin)>,
        pub pos_deletes: Vec<TrackedFile>,
        pub eq_deletes: Vec<TrackedFile>,
    }

    #[derive(Clone)]
    pub struct TrackedFile {
        pub file: DataFileEntry,
        pub spec_id: i32,
        pub sequence_number: i64,
        // Earlier Goose writers put deletes in a data manifest and left
        // their partition tuples unset. They still carry explicit data paths.
        pub legacy_mixed_manifest: bool,
    }
}
pub(crate) use test_internal::FileOrigin;
pub(crate) use test_internal::ParsedManifest;
pub(crate) use test_internal::TrackedFile;

fn live_entries(manifest: &ManifestListEntry) -> Option<usize> {
    let added = usize::try_from(manifest.added_files_count).ok()?;
    let existing = usize::try_from(manifest.existing_files_count).ok()?;
    if manifest.added_rows_count.is_some_and(|rows| rows < 0)
        || manifest.existing_rows_count.is_some_and(|rows| rows < 0)
    {
        return None;
    }
    if (added == 0 && manifest.added_rows_count.is_some_and(|rows| rows > 0))
        || (existing == 0 && manifest.existing_rows_count.is_some_and(|rows| rows > 0))
    {
        return None;
    }
    added.checked_add(existing)
}

/// Maximum number of Parquet footers kept resident per table source.
const RESIDENT_PARQUET_FOOTERS: usize = 256;
/// Soft byte cap for resident Parquet footers + tail buffers per table source.
const MAX_FOOTER_CACHE_BYTES: usize = 64 * 1024 * 1024;

struct CachedIcebergFooter {
    indexes: PageIndexCache,
    file_len: u64,
    metadata: Arc<ParquetMetaData>,
    tail_bytes: Option<bytes::Bytes>,
    exactness: Option<Arc<goose_parquet::endpoints::FooterExactness>>,
    local: Option<PreadFile>,
}

impl CachedIcebergFooter {
    fn remote(
        file_len: u64,
        metadata: Arc<ParquetMetaData>,
        raw_footer: bytes::Bytes,
        tail: bytes::Bytes,
    ) -> exn::Result<Self, IoError> {
        let exactness = crate::parquet_reader::metadata::footer_exactness(
            &raw_footer,
            &crate::parquet_reader::uninterrupted,
        )?;
        Ok(Self {
            indexes: PageIndexCache::default(),
            file_len,
            metadata,
            exactness: exactness.map(Arc::new),
            tail_bytes: Some(tail),
            local: None,
        })
    }

    fn estimated_bytes(&self) -> usize {
        let tail = self.tail_bytes.as_ref().map_or(0, bytes::Bytes::len);
        let rg_meta = self.metadata.num_row_groups().saturating_mul(4096);
        tail.saturating_add(rg_meta).saturating_add(8192)
    }
}

/// Bounded LRU-ish Parquet footer cache mirroring [`GooseFileCache`]: keeps up to
/// [`RESIDENT_PARQUET_FOOTERS`] entries and [`MAX_FOOTER_CACHE_BYTES`] resident while
/// allowing live planned scans holding an `Arc` to share hits via `Weak` entries.
#[derive(Default)]
struct ParquetFooterCache {
    entries: HashMap<String, std::sync::Weak<CachedIcebergFooter>>,
    resident: std::collections::VecDeque<(Arc<CachedIcebergFooter>, usize)>,
    resident_bytes: usize,
}

impl ParquetFooterCache {
    fn get(&self, key: &str) -> Option<Arc<CachedIcebergFooter>> {
        self.entries.get(key)?.upgrade()
    }

    fn live(&self) -> impl Iterator<Item = (&String, Arc<CachedIcebergFooter>)> {
        self.entries
            .iter()
            .filter_map(|(key, footer)| Some((key, footer.upgrade()?)))
    }

    #[cfg(feature = "test-utils")]
    fn len(&self) -> usize {
        self.entries
            .values()
            .filter(|weak| weak.strong_count() > 0)
            .count()
    }

    fn insert(
        &mut self,
        key: String,
        footer: Arc<CachedIcebergFooter>,
    ) -> (Arc<CachedIcebergFooter>, bool) {
        if let Some(existing) = self.get(&key) {
            return (existing, false);
        }
        if self.entries.len() >= 2 * RESIDENT_PARQUET_FOOTERS {
            self.entries.retain(|_, weak| weak.strong_count() > 0);
        }
        let bytes = footer.estimated_bytes();
        self.entries.insert(key, Arc::downgrade(&footer));
        self.resident.push_back((Arc::clone(&footer), bytes));
        self.resident_bytes = self.resident_bytes.saturating_add(bytes);
        while self.resident.len() > RESIDENT_PARQUET_FOOTERS
            || (self.resident_bytes > MAX_FOOTER_CACHE_BYTES && self.resident.len() > 1)
        {
            if let Some((_, evicted)) = self.resident.pop_front() {
                self.resident_bytes = self.resident_bytes.saturating_sub(evicted);
            }
        }
        (footer, true)
    }
}

pub struct IcebergTableSource {
    pub(crate) metadata_location: Option<String>,
    statistics: Option<statistics::SnapshotStatistics>,
    properties: HashMap<String, String>,
    storage_credentials: crate::credentials::StorageCredentials,
    store: Option<Arc<dyn ObjectStore>>,
    object_store_opts: ObjectStoreScanOptions,
    name: String,
    pub(crate) table_dir: PathBuf,
    pub(crate) table_location: String,
    table_uuid: Option<Box<str>>,
    format_version: i32,
    current_snapshot_id: Option<i64>,
    active_snapshot_id: Option<i64>,
    pub(crate) snapshots: Vec<IcebergSnapshot>,
    pub(crate) active_snapshot_summary: HashMap<String, String>,
    next_row_id: Option<i64>,
    pub(crate) schema: Schema,
    pub(crate) ice_fields: Vec<IcebergField>,
    pub(crate) all_schemas: Vec<IcebergSchema>,
    id_to_col_idx: HashMap<i32, usize>,
    name_mapping: Option<Arc<HashMap<String, i32>>>,
    default_spec_id: i32,
    pub(crate) partition_specs: HashMap<i32, PartitionSpec>,
    pub(crate) manifest_list: Vec<ManifestListEntry>,
    pub(crate) data_manifest_indices: Vec<usize>,
    pub(crate) delete_manifest_indices: Vec<usize>,
    allowed_keys: Option<HashSet<String>>,
    pub(crate) manifest_cache: RwLock<HashMap<usize, Arc<ParsedManifest>>>,
    delete_cache: RwLock<LazyDeleteCache>,
    footer_cache: RwLock<ParquetFooterCache>,
    goose_cache: RwLock<GooseFileCache>,
    resolved_dirs: ResolvedDirs,
    pub(crate) all_data_files: RwLock<Option<Vec<DataFileEntry>>>,
    manifests_loaded: AtomicUsize,
    delete_files_loaded: AtomicUsize,
    footer_reads: AtomicUsize,
    pre_pruned: ScanPlanStats,
}

impl IcebergTableSource {
    pub fn write_options(&self) -> exn::Result<goose_ir::SinkOptions, IoError> {
        self.writable_options()?.ok_or_else(|| {
            IoError::invalid_sql("Cannot write the active Iceberg partition spec").into()
        })
    }

    /// Registration can expose a readable table without offering an incompatible sink.
    pub fn writable_options(&self) -> exn::Result<Option<goose_ir::SinkOptions>, IoError> {
        let (Some(uuid), Some(spec)) = (
            &self.table_uuid,
            self.partition_specs.get(&self.default_spec_id),
        ) else {
            return Ok(None);
        };
        let Some(fields) = spec.write_fields(&self.ice_fields) else {
            return Ok(None);
        };
        let mut options = super::metadata::read_write_options(&self.properties)?;
        options.iceberg_temporal_columns = super::metadata::temporal_columns(&self.ice_fields);
        options.iceberg_base_spec = Some(goose_ir::IcebergBaseSpec {
            spec_id: spec.spec_id,
            table_uuid: uuid.clone(),
        });
        if !self.plain_identity_spec(spec) {
            options.iceberg_partitions = fields;
        }
        Ok(Some(options))
    }

    /// File format of new data files, from the table's `write.format.default`.
    pub fn write_data_format(&self) -> exn::Result<IcebergDataFormat, IoError> {
        IcebergDataFormat::from_properties(&self.properties)
    }

    pub fn with_storage_credentials(
        mut self,
        grants: crate::credentials::StorageCredentials,
    ) -> Self {
        self.storage_credentials = grants;
        self
    }

    pub fn storage_credentials(&self) -> Option<&crate::credentials::StorageCredentials> {
        (!self.storage_credentials.is_empty()).then_some(&self.storage_credentials)
    }

    pub(crate) fn storage_credentials_policy(&self) -> &crate::LocationPolicy {
        self.storage_credentials.location_policy()
    }

    pub(crate) fn from_stage_scan(
        name: &str,
        schema: Schema,
        scan: crate::stage_scan::IcebergStageScan,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let check_file = |raw: &str| {
            resolve_checked_iceberg_location(
                Path::new(&scan.table_dir),
                Some(&scan.table_location),
                raw,
                credentials.location_policy(),
            )
            .map(|_| ())
        };
        credentials
            .location_policy()
            .check_read_path(&scan.table_location)?;
        let mut id_to_col_idx = HashMap::with_capacity(scan.ice_fields.len());
        for (idx, f) in scan.ice_fields.iter().enumerate() {
            id_to_col_idx.insert(f.id, idx);
        }
        let name_mapping: Option<Arc<HashMap<String, i32>>> = scan
            .name_mapping
            .map(|entries| Arc::new(entries.into_iter().collect()));
        let partition_specs: HashMap<i32, PartitionSpec> =
            scan.partition_specs.into_iter().collect();

        let mut data = Vec::with_capacity(scan.surviving_data.len());
        let mut total_records = Some(0i64);
        let mut total_bytes = 0i64;
        let mut first_remote: Option<String> =
            crate::is_remote_uri(&scan.table_location).then(|| scan.table_location.clone());
        for entry in scan.surviving_data {
            let tracked = entry.tracked.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            total_records = total_records.and_then(|sum| {
                let count = tracked.file.record_count;
                if count < 0 {
                    None
                } else {
                    sum.checked_add(count)
                }
            });
            total_bytes = total_bytes.saturating_add(tracked.file.file_size_in_bytes.max(0));
            let origin = FileOrigin {
                snapshot_id: None,
                lineage: (entry.first_row_id, entry.sequence_number),
            };
            data.push((tracked, origin));
        }
        let mut pos_deletes = Vec::with_capacity(scan.applicable_pos_deletes.len());
        for d in scan.applicable_pos_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            pos_deletes.push(tracked);
        }
        let mut eq_deletes = Vec::with_capacity(scan.applicable_eq_deletes.len());
        for d in scan.applicable_eq_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            eq_deletes.push(tracked);
        }

        let store: Option<Arc<dyn ObjectStore>> = if data.is_empty() {
            None
        } else if let Some(remote) = first_remote {
            Some(crate::open_store_for_location(
                &remote,
                credentials.clone(),
            )?)
        } else {
            // Local Iceberg data files read directly via OS page cache / pread;
            // never duplicate local filesystem files into the remote object disk cache.
            None
        };

        let mut active_snapshot_summary = HashMap::new();
        if let Some(rows) = total_records {
            active_snapshot_summary.insert("total-records".to_string(), rows.to_string());
        }
        active_snapshot_summary.insert("total-files-size".to_string(), total_bytes.to_string());
        let has_deletes = !pos_deletes.is_empty() || !eq_deletes.is_empty();
        active_snapshot_summary.insert(
            "total-delete-files".to_string(),
            (pos_deletes.len() + eq_deletes.len()).to_string(),
        );

        let mut manifest_list = Vec::new();
        let mut data_manifest_indices = Vec::new();
        let mut delete_manifest_indices = Vec::new();
        let mut manifest_cache: HashMap<usize, Arc<ParsedManifest>> = HashMap::new();
        if !data.is_empty() {
            let idx = manifest_list.len();
            manifest_list.push(ManifestListEntry {
                manifest_path: "<stage-data>".to_string(),
                manifest_length: 0,
                partition_spec_id: scan.default_spec_id,
                content: 0,
                sequence_number: 0,
                min_sequence_number: 0,
                added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                added_files_count: data.len() as i32,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: total_records,
                existing_rows_count: Some(0),
                deleted_rows_count: 0,
                partitions: None,
                first_row_id: None,
            });
            data_manifest_indices.push(idx);
            manifest_cache.insert(
                idx,
                Arc::new(ParsedManifest {
                    data,
                    pos_deletes: Vec::new(),
                    eq_deletes: Vec::new(),
                }),
            );
            if has_deletes {
                let del_idx = manifest_list.len();
                manifest_list.push(ManifestListEntry {
                    manifest_path: "<stage-deletes>".to_string(),
                    manifest_length: 0,
                    partition_spec_id: scan.default_spec_id,
                    content: 1,
                    sequence_number: 0,
                    min_sequence_number: 0,
                    added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                    added_files_count: (pos_deletes.len() + eq_deletes.len()) as i32,
                    existing_files_count: 0,
                    deleted_files_count: 0,
                    added_rows_count: Some(0),
                    existing_rows_count: Some(0),
                    deleted_rows_count: 0,
                    partitions: None,
                    first_row_id: None,
                });
                delete_manifest_indices.push(del_idx);
                manifest_cache.insert(
                    del_idx,
                    Arc::new(ParsedManifest {
                        data: Vec::new(),
                        pos_deletes,
                        eq_deletes,
                    }),
                );
            }
        }

        Ok(Self {
            metadata_location: None,
            statistics: None,
            properties: HashMap::new(),
            storage_credentials: credentials,
            store,
            object_store_opts: ObjectStoreScanOptions::default(),
            name: name.to_owned(),
            table_dir: PathBuf::from(scan.table_dir),
            table_location: scan.table_location,
            table_uuid: None,
            format_version: scan.format_version,
            current_snapshot_id: scan.current_snapshot_id,
            active_snapshot_id: scan.current_snapshot_id,
            snapshots: Vec::new(),
            active_snapshot_summary,
            next_row_id: scan.next_row_id,
            schema,
            ice_fields: scan.ice_fields,
            all_schemas: scan.all_schemas,
            id_to_col_idx,
            name_mapping,
            default_spec_id: scan.default_spec_id,
            partition_specs,
            manifest_list,
            data_manifest_indices,
            delete_manifest_indices,
            allowed_keys: None,
            manifest_cache: RwLock::new(manifest_cache),
            delete_cache: RwLock::new(LazyDeleteCache::default()),
            footer_cache: RwLock::new(ParquetFooterCache::default()),
            goose_cache: RwLock::new(GooseFileCache::default()),
            resolved_dirs: ResolvedDirs::default(),
            all_data_files: RwLock::new(None),
            manifests_loaded: AtomicUsize::new(0),
            delete_files_loaded: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            pre_pruned: ScanPlanStats {
                total_files: scan.pre_pruned_files,
                pruned_files: scan.pre_pruned_files,
                file_counts_incomplete: scan.file_counts_incomplete,
                ..Default::default()
            },
        })
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn open_local_metadata(
        name: String,
        table_dir: PathBuf,
        metadata: IcebergTableMetadata,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_local_metadata_at(name, table_dir, metadata, selector)
    }

    pub(crate) fn open_local_metadata_at(
        name: String,
        table_dir: PathBuf,
        metadata: IcebergTableMetadata,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir,
            metadata,
            selector,
            allowed_keys: None,
            for_compaction: false,
            store: None,
            storage_credentials: Default::default(),
        })
    }

    /// Opens an Apache Iceberg table from either a local table directory (containing `metadata/`)
    /// or a direct local path to a `*.metadata.json` file.
    pub fn open(
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_at(name, table_dir, selector)
    }

    /// Opens an Apache Iceberg table from a local directory or `*.metadata.json` file at a
    /// specific [`IcebergSnapshotSelector`] (current, snapshot ID, or UTC timestamp in ms).
    pub fn open_at(
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let p = table_dir.as_ref();
        let p = goose_ir::GlobalContext::current()
            .absolute_path(p)
            .map_err(|e| crate::local_access_error(p, e))?;
        if p.is_file()
            && p.extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("json"))
        {
            return Self::open_metadata_file_at(name, p, selector);
        }
        let table_dir = p;
        let (_, meta_path) =
            super::metadata::find_latest_metadata_file_with_version(&table_dir.join("metadata"))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let mut table = Self::open_local_metadata_at(name.into(), table_dir, metadata, selector)?;
        table.metadata_location = Some(meta_path.to_string_lossy().into_owned());
        Ok(table)
    }

    pub fn open_metadata_file(
        name: impl Into<String>,
        meta_path: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_metadata_file_at(name, meta_path, selector)
    }

    pub fn open_metadata_file_at(
        name: impl Into<String>,
        meta_path: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let meta_path = meta_path.as_ref();
        let meta_path = goose_ir::GlobalContext::current()
            .absolute_path(meta_path)
            .map_err(|e| crate::local_access_error(meta_path, e))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let table_dir = derive_local_table_dir(&meta_path, &metadata.location);
        let mut table = Self::open_local_metadata_at(name.into(), table_dir, metadata, selector)?;
        table.metadata_location = Some(meta_path.to_string_lossy().into_owned());
        Ok(table)
    }

    /// Opens an Apache Iceberg table from either a remote object-storage URI (`s3://`, `gs://`,
    /// `az://`, `http(s)://`) — pointing to either a table directory or a specific
    /// `*.metadata.json` object — or a local path / `file://` URI, wiring remote tables through
    /// `OpenDalObjectStore` composed under the process-wide `cache2` `CachingObjectStore` when
    /// active.
    pub fn open_location(
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_location_at(name, location, selector, credentials)
    }

    /// Opens an Apache Iceberg table from a local path or remote object-storage URI at the
    /// requested [`IcebergSnapshotSelector`].
    pub fn open_location_at(
        name: impl Into<String>,
        location: &str,
        selector: IcebergSnapshotSelector,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let policy = credentials.location_policy();
        if crate::is_remote_uri(location) || crate::is_stdin_location(location) {
            policy.check_read_path(location)?;
        }
        if crate::is_remote_uri(location) {
            let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
                location,
                credentials.clone(),
            )?);
            // Share the meter before discovery, which reads metadata using this raw store.
            let store = crate::caching::wrap_with_process_cache(opendal.clone());
            if location.trim_end_matches('/').ends_with(".json") {
                return Self::open_with_store_at(name, location, selector, store, credentials);
            }
            let Some((_, meta_uri, metadata)) =
                crate::iceberg::metadata::find_latest_metadata_location_in_store(
                    &opendal, location,
                )?
            else {
                return Err(exn::Exn::new(IoError::table_not_found(format!(
                    "No Iceberg *.metadata.json found under '{}'",
                    crate::redact_uri(location)
                ))));
            };
            return Self::open_loaded_metadata_at(
                name,
                &meta_uri,
                selector,
                store,
                credentials,
                metadata,
            );
        }
        let local_path = crate::absolute_local_path(location)?;
        policy.check_concrete_read_path(&local_path.to_string_lossy())?;
        if policy.local == crate::LocalPathPolicy::Unrestricted {
            let metadata_path = if local_path.is_file() {
                local_path.clone()
            } else {
                super::metadata::find_latest_metadata_file_with_version(
                    &local_path.join("metadata"),
                )?
                .1
            };
            policy.check_concrete_read_path(&metadata_path.to_string_lossy())?;
            let metadata = IcebergTableMetadata::load_from_file(&metadata_path)?;
            let table_dir = if local_path.is_file() {
                derive_local_table_dir(&metadata_path, &metadata.location)
            } else {
                local_path
            };
            let mut table = Self::from_metadata_filtered(IcebergOpenContext {
                name: name.into(),
                table_dir,
                metadata,
                selector,
                allowed_keys: None,
                for_compaction: false,
                store: None,
                storage_credentials: credentials,
            })?;
            table.metadata_location = Some(metadata_path.to_string_lossy().into_owned());
            return Ok(table);
        }
        let metadata_path = if local_path.is_file() {
            local_path
        } else {
            crate::iceberg::metadata::discover_local_metadata_checked(
                &local_path.join("metadata"),
                &policy.local,
            )?
            .map(|(_, path)| path)
            .ok_or_else(|| {
                IoError::table_not_found("No Iceberg metadata at the requested location")
            })?
        };
        let store = crate::OpenDalObjectStore::with_credentials(credentials.clone());
        Self::open_with_store_at(
            name,
            &metadata_path.to_string_lossy(),
            selector,
            Arc::new(store),
            credentials,
        )
    }

    pub(crate) fn open_location_for_compaction(
        name: String,
        location: &str,
        snapshot_id: i64,
        allowed_keys: &HashSet<String>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if !crate::is_remote_uri(location) {
            let local_path = crate::absolute_local_path(location)?;
            let policy = credentials.location_policy();
            policy.check_concrete_read_path(&local_path.to_string_lossy())?;
            let allowed_paths: HashSet<PathBuf> = allowed_keys.iter().map(PathBuf::from).collect();
            let (_, meta_path) = super::metadata::discover_local_metadata_checked(
                &local_path.join("metadata"),
                &policy.local,
            )?
            .ok_or_else(|| {
                IoError::table_not_found("No Iceberg metadata at the requested location")
            })?;
            policy.check_concrete_read_path(&meta_path.to_string_lossy())?;
            let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
            return Self::open_for_compaction(
                name,
                &local_path,
                metadata,
                snapshot_id,
                &allowed_paths,
                credentials,
            );
        }
        let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
            location,
            credentials.clone(),
        )?);
        let store = crate::caching::wrap_with_process_cache(opendal.clone());
        let metadata = if location.trim_end_matches('/').ends_with(".json") {
            let obj_store: Arc<dyn ObjectStore> = opendal.clone();
            IcebergTableMetadata::load_from_store(&obj_store, location)?
        } else {
            let Some((_, _, metadata)) =
                crate::iceberg::metadata::find_latest_metadata_location_in_store(
                    &opendal, location,
                )?
            else {
                return Err(exn::Exn::new(IoError::table_not_found(format!(
                    "No Iceberg *.metadata.json found under '{}'",
                    crate::redact_uri(location)
                ))));
            };
            metadata
        };
        if !crate::is_remote_uri(&metadata.location) {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg table metadata cannot point to a local location"
            ));
        }
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir: PathBuf::new(),
            metadata,
            selector: IcebergSnapshotSelector::SnapshotId(snapshot_id),
            allowed_keys: Some(allowed_keys.clone()),
            for_compaction: true,
            store: Some(store),
            storage_credentials: credentials,
        })
    }

    /// Opens an Apache Iceberg table backed by an explicit [`ObjectStore`] (e.g.
    /// `OpenDalObjectStore`, `CachingObjectStore`, or a test store).
    pub fn open_with_store(
        name: impl Into<String>,
        metadata_location: &str,
        snapshot_id: Option<i64>,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_with_store_at(name, metadata_location, selector, store, credentials)
    }

    /// Opens an Apache Iceberg table backed by an explicit [`ObjectStore`] at the requested
    /// [`IcebergSnapshotSelector`].
    pub fn open_with_store_at(
        name: impl Into<String>,
        metadata_location: &str,
        selector: IcebergSnapshotSelector,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let metadata = IcebergTableMetadata::load_from_store(&store, metadata_location)?;
        Self::open_loaded_metadata_at(
            name,
            metadata_location,
            selector,
            store,
            credentials,
            metadata,
        )
    }

    pub(crate) fn open_loaded_metadata_at(
        name: impl Into<String>,
        metadata_location: &str,
        selector: IcebergSnapshotSelector,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
        metadata: IcebergTableMetadata,
    ) -> exn::Result<Self, IoError> {
        let table_dir = if crate::is_remote_uri(metadata_location) {
            if !crate::is_remote_uri(&metadata.location) && !metadata.snapshots.is_empty() {
                exn::bail!(IoError::access_denied(
                    "Remote Iceberg table metadata cannot point to a local location"
                ));
            }
            PathBuf::new()
        } else {
            derive_local_table_dir(&local_iceberg_path(metadata_location), &metadata.location)
        };
        let mut table = Self::from_metadata_filtered(IcebergOpenContext {
            name: name.into(),
            table_dir,
            metadata,
            selector,
            allowed_keys: None,
            for_compaction: false,
            store: Some(store),
            storage_credentials: credentials,
        })?;
        table.metadata_location = Some(metadata_location.to_owned());
        Ok(table)
    }

    pub(crate) fn open_for_compaction(
        name: String,
        table_dir: &Path,
        metadata: IcebergTableMetadata,
        snapshot_id: i64,
        allowed_keys: &HashSet<PathBuf>,
        storage_credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let allowed: HashSet<String> = allowed_keys
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir: table_dir.to_owned(),
            metadata,
            selector: IcebergSnapshotSelector::SnapshotId(snapshot_id),
            allowed_keys: Some(allowed),
            for_compaction: true,
            store: None,
            storage_credentials,
        })
    }

    pub(crate) fn open_snapshot_files_for_compaction(
        name: String,
        table_dir: PathBuf,
        metadata: IcebergTableMetadata,
        snapshot_id: i64,
        allowed_keys: HashSet<String>,
        store: Option<Arc<dyn ObjectStore>>,
        storage_credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir,
            metadata,
            selector: IcebergSnapshotSelector::SnapshotId(snapshot_id),
            allowed_keys: Some(allowed_keys),
            for_compaction: true,
            store,
            storage_credentials,
        })
    }

    fn from_metadata_filtered(ctx: IcebergOpenContext) -> exn::Result<Self, IoError> {
        let IcebergOpenContext {
            name,
            table_dir,
            metadata,
            selector,
            allowed_keys,
            for_compaction,
            store,
            storage_credentials,
        } = ctx;
        let table_dir = if table_dir.as_os_str().is_empty() {
            table_dir
        } else {
            goose_ir::GlobalContext::current()
                .absolute_path(&table_dir)
                .map_err(|e| crate::local_access_error(&table_dir, e))?
        };
        let is_current = matches!(selector, IcebergSnapshotSelector::Current);
        let snapshot = metadata.resolve_selector(selector)?;
        let historical_schema_id = (!is_current && !for_compaction)
            .then(|| snapshot.and_then(|s| s.schema_id))
            .flatten();
        let ice_schema = if let Some(id) = historical_schema_id {
            metadata
                .schemas
                .iter()
                .find(|schema| schema.schema_id == id)
                .ok_or_else(|| {
                    IoError::data_corruption(format!(
                        "Iceberg snapshot references unknown schema {id}"
                    ))
                })?
        } else {
            metadata.current_schema()?
        };
        let (mut schema, id_to_col_idx) = iceberg_schema_to_ir(ice_schema)?;
        let mut ice_fields = ice_schema.fields.clone();
        if for_compaction && metadata.format_version >= 3 {
            for (id, name) in [
                (ROW_ID, "_row_id"),
                (LAST_UPDATED_SEQUENCE, "_last_updated_sequence_number"),
            ] {
                if schema.index_of(name).is_some() || id_to_col_idx.contains_key(&id) {
                    return Err(exn::Exn::new(IoError::cas_conflict(format!(
                        "Reserved Iceberg lineage field conflicts with user schema: {name}"
                    ))));
                }
                schema
                    .fields
                    .push(goose_ir::Field::new(name, DataType::Int64, true));
                ice_fields.push(IcebergField {
                    doc: None,
                    id,
                    name: name.into(),
                    required: false,
                    field_type: serde_json::json!("long"),
                    initial_default: None,
                    write_default: None,
                });
            }
        }
        let name_mapping = metadata.name_mapping()?;
        let table_location = metadata.location.clone();
        let default_spec_id = metadata.default_spec_id;
        let partition_specs: HashMap<i32, PartitionSpec> = metadata
            .partition_specs
            .iter()
            .cloned()
            .map(|spec| (spec.spec_id, spec))
            .collect();

        let active_snapshot_summary = snapshot.map(|s| s.summary.clone()).unwrap_or_default();

        // Read ONLY the manifest list during open() — individual manifest Avro files and
        // delete files are loaded lazily after partition pruning in plan_morsels().
        let manifest_list = if let Some(snapshot) = snapshot {
            let ml_key = resolve_checked_iceberg_location(
                &table_dir,
                Some(&table_location),
                &snapshot.manifest_list,
                storage_credentials.location_policy(),
            )?;
            read_manifest_list_at(store.as_ref(), &ml_key)?
        } else {
            Vec::new()
        };

        let mut data_manifest_indices = Vec::new();
        let mut delete_manifest_indices = Vec::new();
        for (idx, m) in manifest_list.iter().enumerate() {
            if m.content == 1 {
                delete_manifest_indices.push(idx);
            } else {
                data_manifest_indices.push(idx);
            }
        }

        let active_snapshot_id = snapshot.map(|s| s.snapshot_id);
        let statistics = snapshot
            .filter(|_| allowed_keys.is_none() && !for_compaction)
            .map(|snapshot| statistics::SnapshotStatistics::new(snapshot.snapshot_id, &metadata));
        Ok(Self {
            metadata_location: None,
            statistics,
            properties: metadata.properties,
            storage_credentials,
            store,
            object_store_opts: ObjectStoreScanOptions::default(),
            name,
            table_dir,
            table_location,
            table_uuid: (!metadata.table_uuid.is_empty())
                .then(|| metadata.table_uuid.into_boxed_str()),
            format_version: metadata.format_version,
            current_snapshot_id: metadata.current_snapshot_id,
            active_snapshot_id,
            snapshots: metadata.snapshots,
            active_snapshot_summary,
            next_row_id: metadata.next_row_id,
            schema,
            ice_fields,
            all_schemas: metadata.schemas,
            id_to_col_idx,
            name_mapping: name_mapping.map(Arc::new),
            default_spec_id,
            partition_specs,
            manifest_list,
            data_manifest_indices,
            delete_manifest_indices,
            allowed_keys,
            manifest_cache: RwLock::new(HashMap::new()),
            delete_cache: RwLock::new(LazyDeleteCache::default()),
            footer_cache: RwLock::new(ParquetFooterCache::default()),
            goose_cache: RwLock::new(GooseFileCache::default()),
            resolved_dirs: ResolvedDirs::default(),
            all_data_files: RwLock::new(None),
            manifests_loaded: AtomicUsize::new(0),
            delete_files_loaded: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            pre_pruned: ScanPlanStats::default(),
        })
    }

    /// Reopen a snapshot through the same metadata and storage grant that resolved this table.
    pub fn at_snapshot(&self, name: &str, id: i64) -> exn::Result<Self, IoError> {
        self.at_selector(name, IcebergSnapshotSelector::SnapshotId(id))
    }

    /// Reopen the snapshot active at or before `timestamp_ms` (UTC epoch milliseconds) through
    /// the same metadata and storage grant that resolved this table.
    pub fn at_timestamp_ms(&self, name: &str, timestamp_ms: i64) -> exn::Result<Self, IoError> {
        self.at_selector(name, IcebergSnapshotSelector::TimestampMs(timestamp_ms))
    }

    /// Reopen a named Iceberg branch through the same metadata and storage grant that resolved
    /// this table.
    pub fn at_branch(&self, name: &str, branch: impl Into<String>) -> exn::Result<Self, IoError> {
        self.at_selector(name, IcebergSnapshotSelector::Branch(branch.into()))
    }

    /// Reopen a named Iceberg tag through the same metadata and storage grant that resolved this
    /// table.
    pub fn at_tag(&self, name: &str, tag: impl Into<String>) -> exn::Result<Self, IoError> {
        self.at_selector(name, IcebergSnapshotSelector::Tag(tag.into()))
    }

    /// Reopen the table at a specific [`IcebergSnapshotSelector`] through the same metadata and
    /// storage grant that resolved this table.
    pub fn at_selector(
        &self,
        name: &str,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let location = self
            .metadata_location
            .as_deref()
            .ok_or_else(|| IoError::invalid_sql("Snapshot metadata unavailable on this source"))?;
        if let Some(store) = &self.store {
            Self::open_with_store_at(
                name,
                location,
                selector,
                store.clone(),
                self.storage_credentials.clone(),
            )
        } else {
            Self::open_location_at(name, location, selector, self.storage_credentials.clone())
        }
    }

    pub fn table_dir(&self) -> &Path {
        &self.table_dir
    }

    pub fn table_location(&self) -> &str {
        &self.table_location
    }

    pub fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    pub fn object_store(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.store.as_ref()
    }

    pub fn format_version(&self) -> i32 {
        self.format_version
    }

    pub(crate) fn default_spec_id(&self) -> i32 {
        self.default_spec_id
    }

    pub(crate) fn table_properties(&self) -> &HashMap<String, String> {
        &self.properties
    }

    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }

    pub fn active_snapshot_id(&self) -> Option<i64> {
        self.active_snapshot_id
    }

    pub fn snapshots(&self) -> &[IcebergSnapshot] {
        &self.snapshots
    }

    pub fn next_row_id(&self) -> Option<i64> {
        self.next_row_id
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key).map(String::as_str)
    }

    /// Appends two synthetic row-locator columns (`file_col: Utf8`, `pos_col: Int64`) exposing
    /// each live row's manifest `file_path` and 0-based file row position across both Parquet and
    /// `.goose` data files after all active delete vectors and equality deletes are applied.
    pub fn with_row_locator_columns(
        self,
        file_col: &str,
        pos_col: &str,
    ) -> exn::Result<Self, IoError> {
        self.with_row_locator_columns_inner(file_col, pos_col, None)
    }

    /// Appends Iceberg row locator columns (`file_col`, `pos_col`) plus a nullable Iceberg v3
    /// `_row_id` lineage column (`row_id_col`, field ID `2147483540`) so `UPDATE` and `MERGE`
    /// preserve existing row lineage across rewrites.
    pub fn with_row_locator_and_lineage_columns(
        self,
        file_col: &str,
        pos_col: &str,
        row_id_col: &str,
    ) -> exn::Result<Self, IoError> {
        self.with_row_locator_columns_inner(file_col, pos_col, Some(row_id_col))
    }

    fn with_row_locator_columns_inner(
        mut self,
        file_col: &str,
        pos_col: &str,
        row_id_col: Option<&str>,
    ) -> exn::Result<Self, IoError> {
        use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
        use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;

        if file_col.is_empty() || pos_col.is_empty() || file_col.eq_ignore_ascii_case(pos_col) {
            exn::bail!(IoError::invalid_sql(
                "Iceberg row locator column names must be non-empty and distinct"
            ));
        }
        let mut extras: Vec<(i32, &str, DataType, &str, bool)> = vec![
            (
                POS_DELETE_FILE_PATH_FIELD_ID,
                file_col,
                DataType::Utf8,
                "string",
                false,
            ),
            (
                POS_DELETE_POS_FIELD_ID,
                pos_col,
                DataType::Int64,
                "long",
                false,
            ),
        ];
        if let Some(rid) = row_id_col {
            if rid.is_empty()
                || rid.eq_ignore_ascii_case(file_col)
                || rid.eq_ignore_ascii_case(pos_col)
            {
                exn::bail!(IoError::invalid_sql(
                    "Iceberg row lineage column name must be non-empty and distinct from locator columns"
                ));
            }
            extras.push((ROW_ID, rid, DataType::Int64, "long", true));
        }
        for (id, name, dt, ice_ty, nullable) in extras {
            if self
                .schema
                .fields
                .iter()
                .any(|f| f.name.eq_ignore_ascii_case(name))
                || self.id_to_col_idx.contains_key(&id)
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Iceberg row locator column conflicts with existing schema field: {name}"
                )));
            }
            let idx = self.schema.fields.len();
            self.schema
                .fields
                .push(goose_ir::Field::new(name, dt, nullable));
            self.ice_fields.push(IcebergField {
                id,
                name: name.into(),
                required: !nullable,
                field_type: serde_json::json!(ice_ty),
                doc: None,
                initial_default: None,
                write_default: None,
            });
            self.id_to_col_idx.insert(id, idx);
        }
        Ok(self)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn loaded_manifest_count(&self) -> usize {
        self.manifests_loaded.load(Ordering::Relaxed)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn loaded_delete_file_count(&self) -> usize {
        self.delete_files_loaded.load(Ordering::Relaxed)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn cached_footer_count(&self) -> usize {
        self.footer_cache.read().len()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn parquet_footer_reads(&self) -> usize {
        self.footer_reads.load(Ordering::Relaxed)
    }

    /// Returns all live data files in this snapshot, lazily loading all data manifests and
    /// caching the result only when every manifest succeeds (avoiding permanent error poisoning on
    /// transient object-storage failures).
    pub fn try_data_files(&self) -> exn::Result<Vec<DataFileEntry>, IoError> {
        {
            let guard = self.all_data_files.read();
            if let Some(files) = guard.as_ref() {
                return Ok(files.clone());
            }
        }
        self.prefetch_staged_manifests_and_footers(&[], false, false, false, None)?;
        let mut out = Vec::new();
        for &idx in &self.data_manifest_indices {
            let parsed = self.load_manifest_cached(idx)?;
            for (tf, _) in &parsed.data {
                out.push(tf.file.clone());
            }
        }
        let mut guard = self.all_data_files.write();
        let cached = guard.get_or_insert_with(|| out.clone());
        Ok(cached.clone())
    }

    /// Best-effort convenience wrapper over [`Self::try_data_files`]. Does not poison the cache on
    /// transient errors.
    pub fn data_files(&self) -> Vec<DataFileEntry> {
        self.try_data_files().unwrap_or_default()
    }

    pub fn delete_file_count(&self) -> usize {
        self.try_delete_file_count().unwrap_or_default()
    }

    pub fn try_delete_file_count(&self) -> exn::Result<usize, IoError> {
        if let Some(total) = self
            .active_snapshot_summary
            .get("total-delete-files")
            .and_then(|s| s.parse::<usize>().ok())
        {
            return Ok(total);
        }
        // List counts can understate live deletes, and legacy data manifests can contain them too.
        let mut count = 0;
        for idx in 0..self.manifest_list.len() {
            let parsed = self.load_manifest_cached(idx)?;
            count += parsed.pos_deletes.len() + parsed.eq_deletes.len();
        }
        Ok(count)
    }

    fn listed_delete_file_count(&self) -> Option<usize> {
        let cache = self.manifest_cache.read();
        self.delete_manifest_indices
            .iter()
            .try_fold(0usize, |total, &idx| {
                let files = match cache.get(&idx) {
                    Some(parsed) => parsed.pos_deletes.len() + parsed.eq_deletes.len(),
                    None => live_entries(&self.manifest_list[idx])?,
                };
                total.checked_add(files)
            })
    }

    /// Returns the Iceberg field IDs corresponding to each column in `self.schema()`.
    pub fn field_ids(&self) -> Vec<i32> {
        self.ice_fields
            .iter()
            .take(self.schema.len())
            .map(|f| f.id)
            .collect()
    }

    pub(crate) fn iceberg_fields(&self) -> &[IcebergField] {
        &self.ice_fields
    }

    fn plain_identity_spec(&self, spec: &PartitionSpec) -> bool {
        spec.fields.iter().all(|field| {
            field.transform.eq_ignore_ascii_case("identity")
                && field
                    .source(&self.ice_fields)
                    .is_some_and(|f| f.name == field.name)
        })
    }

    /// Returns identity partition column names of the active partition spec (useful when
    /// registering an external Iceberg table for subsequent `INSERT INTO`).
    pub fn partition_columns(&self) -> Vec<String> {
        let Some(spec) = self.partition_specs.get(&self.default_spec_id) else {
            return Vec::new();
        };
        if self.plain_identity_spec(spec) {
            spec.fields.iter().map(|f| f.name.clone()).collect()
        } else {
            Vec::new()
        }
    }

    /// Resolves any Iceberg child location (metadata, manifest, data, or delete file) under this
    /// table's [`LocationPolicy`] and remote-to-local containment invariant.
    pub(crate) fn resolve_checked_location(&self, raw: &str) -> exn::Result<String, IoError> {
        resolve_checked_iceberg_location(
            &self.table_dir,
            Some(&self.table_location),
            raw,
            self.storage_credentials.location_policy(),
        )
    }

    /// Loads (or returns cached) Parquet metadata for `file_key` — avoiding repeat footer I/O
    /// and Thrift parsing across queries.
    pub fn load_cached_parquet_metadata(
        &self,
        raw_file_path: &str,
    ) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
        let resolved = self.resolve_checked_location(raw_file_path)?;
        let footer = self.load_footer_cached(&resolved, None)?;
        Ok((footer.file_len, Arc::clone(&footer.metadata)))
    }

    /// Inspects Parquet field IDs and Iceberg temporal logical types from a data file footer.
    #[cfg(feature = "test-utils")]
    pub fn parquet_column_temporal_types(
        &self,
        raw_file_path: &str,
    ) -> exn::Result<Vec<(i32, Option<goose_ir::plan::IcebergTemporalType>)>, IoError> {
        use goose_ir::plan::IcebergTemporalType;
        use parquet::basic::LogicalType;
        use parquet::basic::TimeUnit;

        let (_, footer) = self.load_cached_parquet_metadata(raw_file_path)?;
        Ok(footer
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|column| {
                let id = column.self_type().get_basic_info().id();
                let temporal = match column.logical_type_ref() {
                    Some(lt) if *lt == LogicalType::time(false, TimeUnit::MICROS) => {
                        Some(IcebergTemporalType::Time)
                    }
                    Some(lt) if *lt == LogicalType::timestamp(true, TimeUnit::MICROS) => {
                        Some(IcebergTemporalType::Timestamptz)
                    }
                    Some(lt) if *lt == LogicalType::timestamp(false, TimeUnit::MICROS) => {
                        Some(IcebergTemporalType::Timestamp)
                    }
                    Some(lt) if *lt == LogicalType::timestamp(true, TimeUnit::NANOS) => {
                        Some(IcebergTemporalType::TimestamptzNs)
                    }
                    Some(lt) if *lt == LogicalType::timestamp(false, TimeUnit::NANOS) => {
                        Some(IcebergTemporalType::TimestampNs)
                    }
                    _ => None,
                };
                (id, temporal)
            })
            .collect())
    }

    /// Returns the split count (Parquet row groups or `.goose` stripes) of a manifest data file.
    pub fn data_file_row_group_count(&self, df: &DataFileEntry) -> exn::Result<usize, IoError> {
        match crate::iceberg::metadata::IcebergDataFormat::of_manifest(&df.file_format) {
            Some(crate::iceberg::metadata::IcebergDataFormat::Parquet) => {
                let (_, pq_meta) = self.load_cached_parquet_metadata(&df.file_path)?;
                Ok(pq_meta.num_row_groups())
            }
            Some(crate::iceberg::metadata::IcebergDataFormat::Goose) => {
                let resolved = self.resolve_checked_location(&df.file_path)?;
                let known_len = u64::try_from(df.file_size_in_bytes)
                    .ok()
                    .filter(|&len| len > 0);
                let file = self.load_goose_cached(&resolved, known_len)?;
                Ok(file.stripes.len())
            }
            None => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Iceberg data file format '{}' for '{}'",
                df.file_format, df.file_path
            ))),
        }
    }

    fn manifest_expected_bytes(&self, manifest_idx: usize) -> Option<usize> {
        self.manifest_list
            .get(manifest_idx)
            .and_then(|entry| (entry.manifest_length > 0).then_some(entry.manifest_length as usize))
    }

    pub(crate) fn load_manifest_cached(
        &self,
        manifest_idx: usize,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        // The manifest list states every manifest's length, so the read needs no
        // size probe. A zero means the writer did not record it.
        let expected = self.manifest_expected_bytes(manifest_idx);
        self.load_manifest(manifest_idx, expected)
    }

    pub(crate) fn build_parsed_manifest(
        &self,
        manifest_idx: usize,
        entries: Vec<ManifestEntry>,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        let manifest = &self.manifest_list[manifest_idx];
        let mut data = Vec::new();
        let mut pos_deletes = Vec::new();
        let mut eq_deletes = Vec::new();
        for entry in entries {
            if entry.status == 2 {
                continue;
            }
            if !matches!(entry.status, 0 | 1) || entry.data_file.record_count < 0 {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Invalid Iceberg manifest entry status or row count",
                )));
            }
            let tracked = TrackedFile {
                file: entry.data_file,
                spec_id: manifest.partition_spec_id,
                sequence_number: entry.sequence_number.unwrap_or(manifest.sequence_number),
                legacy_mixed_manifest: manifest.content == 0,
            };
            match tracked.file.content {
                0 => {
                    if let Some(ref allowed) = self.allowed_keys {
                        let key = self.data_file_key(&tracked.file.file_path);
                        if !allowed.contains(&key) {
                            continue;
                        }
                    }
                    // Only newly added files inherit the manifest's snapshot. Rewritten
                    // manifests can contain existing files from several schema versions.
                    let origin = FileOrigin {
                        snapshot_id: entry
                            .snapshot_id
                            .or((entry.status == 1).then_some(manifest.added_snapshot_id)),
                        lineage: (entry.first_row_id, tracked.sequence_number),
                    };
                    data.push((tracked, origin));
                }
                1 => pos_deletes.push(tracked),
                2 => eq_deletes.push(tracked),
                other => {
                    return Err(exn::Exn::new(IoError::invalid_sql(format!(
                        "Unsupported Iceberg data file content type {other}"
                    ))));
                }
            }
        }
        let parsed = Arc::new(ParsedManifest {
            data,
            pos_deletes,
            eq_deletes,
        });
        let mut guard = self.manifest_cache.write();
        let cached = match guard.entry(manifest_idx) {
            std::collections::hash_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.manifests_loaded.fetch_add(1, Ordering::Relaxed);
                Arc::clone(slot.insert(parsed))
            }
        };
        Ok(cached)
    }

    fn load_manifest(
        &self,
        manifest_idx: usize,
        expected_bytes: Option<usize>,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        {
            let guard = self.manifest_cache.read();
            if let Some(parsed) = guard.get(&manifest_idx) {
                return Ok(Arc::clone(parsed));
            }
        }
        let manifest = &self.manifest_list[manifest_idx];
        let m_key = self.resolve_checked_location(&manifest.manifest_path)?;
        let entries = read_snapshot_manifest_at_with_schemas(
            self.store.as_ref(),
            &m_key,
            manifest,
            expected_bytes,
            &self.all_schemas,
        )?;
        self.build_parsed_manifest(manifest_idx, entries)
    }

    fn store_cached_footer(
        &self,
        resolved_key: String,
        footer: Arc<CachedIcebergFooter>,
    ) -> Arc<CachedIcebergFooter> {
        let mut guard = self.footer_cache.write();
        let (cached, inserted) = guard.insert(resolved_key, footer);
        if inserted {
            self.footer_reads.fetch_add(1, Ordering::Relaxed);
        }
        cached
    }

    fn load_footer_cached(
        &self,
        resolved_key: &str,
        known_len: Option<u64>,
    ) -> exn::Result<Arc<CachedIcebergFooter>, IoError> {
        {
            let guard = self.footer_cache.read();
            if let Some(footer) = guard.get(resolved_key) {
                return Ok(footer);
            }
        }
        let footer = if let Some(ref store) = self.store {
            let (file_len, metadata, raw_footer, tail) =
                load_parquet_metadata_and_tail_with_len(store, resolved_key, false, known_len)?;
            Arc::new(CachedIcebergFooter::remote(
                file_len, metadata, raw_footer, tail,
            )?)
        } else {
            let path = Path::new(resolved_key);
            let pread = PreadFile::open(path)?;
            let (metadata, exactness) = crate::parquet_reader::metadata::read_local_with_exactness(
                &pread,
                path,
                &mut Vec::new(),
                &crate::parquet_reader::uninterrupted,
            )?;
            Arc::new(CachedIcebergFooter {
                indexes: PageIndexCache::default(),
                file_len: pread.len(),
                metadata,
                exactness,
                tail_bytes: None,
                local: Some(pread),
            })
        };
        Ok(self.store_cached_footer(resolved_key.to_owned(), footer))
    }

    fn is_data_file_pruned(&self, tracked: &TrackedFile, zone_filters: &[Expr]) -> bool {
        let part_spec = self.partition_specs.get(&tracked.spec_id);
        let file_stats = self.build_data_file_stats(&tracked.file);
        can_prune_with_filters(zone_filters, &self.schema, &file_stats)
            || part_spec.is_some_and(|spec| {
                self.can_prune_data_partition(&tracked.file, spec, zone_filters)
            })
    }

    pub(super) fn open_parquet_reader(
        &self,
        key: &str,
    ) -> exn::Result<(Arc<ParquetMetaData>, IcebergParquetReader), IoError> {
        if let Some(ref store) = self.store {
            let file_len = {
                let store = Arc::clone(store);
                let key = key.to_owned();
                crate::run_io(async move { store.file_len(&key).await })?
            };
            let chunk_reader = CachedChunkReader::new(
                CachedObjectReader::new(Arc::clone(store), key.to_owned())
                    .without_scan_byte_budget(),
                file_len,
            );
            let reader = Arc::new(
                SerializedFileReader::new(chunk_reader)
                    .map_err(crate::object_store::parquet_error_to_io)?,
            );
            let meta = Arc::new(reader.metadata().clone());
            Ok((meta, IcebergParquetReader::Store(reader)))
        } else {
            let pread = PreadFile::open(Path::new(key))?;
            let reader = Arc::new(SerializedFileReader::new(pread).map_err(|e| {
                IoError::data_corruption(format!("Failed to read parquet {key}: {e}"))
            })?);
            let meta = Arc::new(reader.metadata().clone());
            Ok((meta, IcebergParquetReader::Local(reader)))
        }
    }

    pub(crate) fn can_prune_manifest(
        &self,
        manifest: &ManifestListEntry,
        zone_filters: &[Expr],
    ) -> bool {
        if zone_filters.is_empty() {
            return false;
        }
        let (Some(summaries), Some(spec)) = (
            manifest.partitions.as_ref(),
            self.partition_specs.get(&manifest.partition_spec_id),
        ) else {
            return false;
        };
        if summaries.len() != spec.fields.len() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema).with_fields(&self.ice_fields);
        for (field, summary) in spec.fields.iter().zip(summaries) {
            if let (Some(&column), Some(transform)) = (
                field
                    .single_source_id()
                    .and_then(|id| self.id_to_col_idx.get(&id)),
                Transform::parse(&field.transform),
            ) {
                pruner.add_summary(column, transform, summary);
            }
        }
        pruner.can_prune(zone_filters)
    }

    fn can_prune_data_manifest(&self, manifest: &ManifestListEntry, filters: &[Expr]) -> bool {
        // Guard against legacy mixed `content == 0` manifests that may embed deletes with unset
        // partition tuples (`contains_null` or missing partition summaries) when the snapshot may
        // contain delete files.
        let snapshot_may_have_deletes = self
            .active_snapshot_summary
            .get("total-delete-files")
            .is_none_or(|s| s != "0");
        let may_carry_legacy_deletes = snapshot_may_have_deletes
            && manifest
                .partitions
                .as_ref()
                .is_none_or(|ps| ps.is_empty() || ps.iter().any(|p| p.contains_null));
        !may_carry_legacy_deletes && self.can_prune_manifest(manifest, filters)
    }

    // Legacy writers could mix deletes into data manifests. A list count is usable
    // only when separate delete manifests account for all live deletes.
    fn data_manifests_may_mix_deletes(&self) -> bool {
        let Some(deletes) = self
            .active_snapshot_summary
            .get("total-delete-files")
            .and_then(|s| s.parse::<usize>().ok())
        else {
            return true;
        };
        self.listed_delete_file_count() != Some(deletes)
    }

    fn live_data_file_count(&self, idx: usize, may_mix_deletes: bool) -> Option<usize> {
        if let Some(parsed) = self.manifest_cache.read().get(&idx) {
            return Some(parsed.data.len());
        }
        let count = live_entries(&self.manifest_list[idx])?;
        (count == 0 || !may_mix_deletes).then_some(count)
    }

    fn prune_data_manifests(
        &self,
        zone_filters: &[Expr],
        has_empty_rf: bool,
        owned: Option<&HashSet<String>>,
    ) -> exn::Result<(Vec<Arc<ParsedManifest>>, ScanPlanStats), IoError> {
        let mut surviving_manifests = Vec::new();
        // A worker's assignment already excludes every file pruned by the shared listing.
        let mut stats = match owned {
            Some(files) => ScanPlanStats {
                total_files: files.len(),
                ..Default::default()
            },
            None => self.pre_pruned.clone(),
        };
        let may_mix_deletes = owned.is_none() && self.data_manifests_may_mix_deletes();
        for &m_idx in &self.data_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if has_empty_rf || self.can_prune_data_manifest(manifest, zone_filters) {
                if owned.is_none() {
                    match self.live_data_file_count(m_idx, may_mix_deletes) {
                        Some(count) => stats.total_files += count,
                        None => stats.file_counts_incomplete = true,
                    }
                }
                continue;
            }
            let parsed = self.load_manifest_cached(m_idx)?;
            if owned.is_none() {
                stats.total_files += parsed.data.len();
            }
            surviving_manifests.push(parsed);
        }
        Ok((surviving_manifests, stats))
    }

    fn collect_surviving_data_entries<'a>(
        &self,
        surviving_manifests: &'a [Arc<ParsedManifest>],
        zone_filters: &[Expr],
        owned: Option<&HashSet<String>>,
        stats: &mut ScanPlanStats,
    ) -> exn::Result<PrunedManifestScan<'a>, IoError> {
        let mut surviving = Vec::new();
        let mut legacy_pos_deletes = Vec::new();
        let mut legacy_eq_deletes = Vec::new();
        let mut seen_data_keys = HashSet::new();

        for parsed in surviving_manifests {
            legacy_pos_deletes.extend(parsed.pos_deletes.iter().cloned());
            legacy_eq_deletes.extend(parsed.eq_deletes.iter().cloned());
            for (tracked, origin) in &parsed.data {
                if owned.is_some_and(|files| !files.contains(&tracked.file.file_path)) {
                    continue;
                }
                let file_key = self.data_file_key(&tracked.file.file_path);
                if !seen_data_keys.insert(file_key.clone()) {
                    return Err(exn::Exn::new(IoError::internal(
                        "Iceberg snapshot lists a data file more than once",
                    )));
                }
                if self.is_data_file_pruned(tracked, zone_filters) {
                    continue;
                }
                surviving.push(SurvivingDataEntry {
                    file_key,
                    tracked,
                    lineage: origin.lineage,
                });
            }
        }

        // Count files before row-group pruning. An empty runtime filter may
        // reject every owned file without visiting its individual manifest entry.
        stats.pruned_files = stats.total_files - surviving.len();
        Ok(PrunedManifestScan {
            surviving,
            legacy_pos_deletes,
            legacy_eq_deletes,
        })
    }

    fn can_prune_data_partition(
        &self,
        file: &DataFileEntry,
        spec: &PartitionSpec,
        filters: &[Expr],
    ) -> bool {
        if filters.is_empty() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema).with_fields(&self.ice_fields);
        for field in &spec.fields {
            if let (Some(&column), Some(transform), Some(value)) = (
                field
                    .single_source_id()
                    .and_then(|id| self.id_to_col_idx.get(&id)),
                Transform::parse(&field.transform),
                file.partition.get(&field.name),
            ) {
                pruner.add_file(column, transform, value.as_ref());
            }
        }
        pruner.can_prune(filters)
    }

    fn build_data_file_stats(&self, df: &DataFileEntry) -> Vec<Option<ColumnStats>> {
        let mut out = vec![None; self.schema.len()];

        for (&field_id, &col_idx) in &self.id_to_col_idx {
            if matches!(
                field_id,
                crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID
                    | crate::iceberg::writer::POS_DELETE_POS_FIELD_ID
            ) {
                continue;
            }
            let dt = &self.schema.field(col_idx).data_type;
            let decode = |bounds: &HashMap<i32, Vec<u8>>| {
                self.ice_fields[col_idx].decode_bound(bounds.get(&field_id)?, dt)
            };
            let (mut min, mut max) = (decode(&df.lower_bounds), decode(&df.upper_bounds));
            // Some writers order UUID bounds as signed integers. Reversed bounds prove nothing.
            if self.ice_fields[col_idx].stored_type() == Some(StoredType::Uuid)
                && let (Some(lo), Some(hi)) = (&min, &max)
                && lo > hi
            {
                (min, max) = (None, None);
            }
            let null_count = df
                .null_value_counts
                .get(&field_id)
                .map(|&c| c.max(0) as u64);
            let nan_count = df
                .nan_value_counts
                .get(&field_id)
                .and_then(|&n| u64::try_from(n).ok());
            if min.is_some() || max.is_some() || null_count.is_some() || nan_count.is_some() {
                out[col_idx] = Some(ColumnStats {
                    min,
                    max,
                    null_count,
                    nan_count,
                });
            }
        }

        out
    }
}

/// Iceberg stores column sizes under primitive field IDs, including list elements
/// and map keys and values. An incomplete type cannot establish the set of leaves.
fn collect_leaf_ids(id: i32, ty: &Value, ids: &mut HashSet<i32>) -> Option<()> {
    let field_id = |v: &Value| i32::try_from(v.as_i64()?).ok();
    if ty.is_string() {
        ids.insert(id);
    } else {
        match ty.get("type")?.as_str()? {
            "struct" => {
                for field in ty.get("fields")?.as_array()? {
                    collect_leaf_ids(field_id(&field["id"])?, &field["type"], ids)?;
                }
            }
            "list" => collect_leaf_ids(field_id(&ty["element-id"])?, &ty["element"], ids)?,
            "map" => {
                collect_leaf_ids(field_id(&ty["key-id"])?, &ty["key"], ids)?;
                collect_leaf_ids(field_id(&ty["value-id"])?, &ty["value"], ids)?;
            }
            _ => return None,
        }
    }
    Some(())
}

#[derive(Default)]
struct ResidentEqDeleteIndex {
    global: Vec<TrackedFile>,
    by_spec_partition: HashMap<deletes::PartitionBucketKey, Vec<TrackedFile>>,
}

impl ResidentEqDeleteIndex {
    fn is_empty(&self) -> bool {
        self.global.is_empty() && self.by_spec_partition.is_empty()
    }
}

impl IcebergTableSource {
    /// Only surviving manifests need to be resident. Never trigger lazy loading for costing.
    fn resident_data_bytes(
        &self,
        filters: &[Expr],
        mut file_bytes: impl FnMut(&TrackedFile, &FileOrigin) -> Option<u64>,
    ) -> Option<u64> {
        let manifests = self.manifest_cache.read();
        let mut bytes = 0u64;
        for &idx in &self.data_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            for (tracked, origin) in &manifests.get(&idx)?.data {
                if filters.is_empty() || !self.is_data_file_pruned(tracked, filters) {
                    bytes = bytes.checked_add(file_bytes(tracked, origin)?)?;
                }
            }
        }
        Some(bytes)
    }

    fn snapshot_schema(&self, snapshot_id: i64) -> Option<&IcebergSchema> {
        let schema_id = self
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == snapshot_id)?
            .schema_id?;
        self.all_schemas.iter().find(|s| s.schema_id == schema_id)
    }

    fn snapshot_leaf_ids(&self, snapshot_id: i64) -> Option<HashSet<i32>> {
        let schema = self.snapshot_schema(snapshot_id)?;
        let mut ids = HashSet::new();
        for field in &schema.fields {
            collect_leaf_ids(field.id, &field.field_type, &mut ids)?;
        }
        Some(ids)
    }

    /// Collect resident equality-delete entries from surviving delete and legacy data manifests,
    /// indexed by partition bucket and sorted by sequence number for O(log M) lookup per file.
    /// Returns `None` if equality deletes may exist and any surviving delete manifest is not
    /// cached in memory or any resident equality delete lacks `equality_ids` (zero I/O).
    fn resident_eq_deletes(&self, filters: &[Expr]) -> Option<ResidentEqDeleteIndex> {
        if self
            .active_snapshot_summary
            .get("total-equality-deletes")
            .is_some_and(|s| s == "0")
        {
            return Some(ResidentEqDeleteIndex::default());
        }
        let manifests = self.manifest_cache.read();
        let mut all = Vec::new();
        for &idx in &self.delete_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            all.extend(manifests.get(&idx)?.eq_deletes.iter().cloned());
        }
        for &idx in &self.data_manifest_indices {
            if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                continue;
            }
            if let Some(parsed) = manifests.get(&idx) {
                all.extend(parsed.eq_deletes.iter().cloned());
            }
        }
        let mut index = ResidentEqDeleteIndex::default();
        for delete in all {
            if delete.file.equality_ids.is_empty() {
                return None;
            }
            if delete.file.record_count == 0 {
                continue;
            }
            let is_unpartitioned = delete.legacy_mixed_manifest
                || self
                    .partition_specs
                    .get(&delete.spec_id)
                    .is_some_and(|spec| spec.fields.is_empty());
            if is_unpartitioned {
                index.global.push(delete);
            } else {
                let key = deletes::partition_bucket_key(delete.spec_id, &delete.file.partition);
                index.by_spec_partition.entry(key).or_default().push(delete);
            }
        }
        index.global.sort_unstable_by_key(|d| d.sequence_number);
        for bucket in index.by_spec_partition.values_mut() {
            bucket.sort_unstable_by_key(|d| d.sequence_number);
        }
        Some(index)
    }

    /// Local path resolution normally probes the filesystem for relocated tables.
    /// Use only the declared location here and treat a cache miss as unknown.
    fn resident_footer(&self, raw: &str) -> Option<Arc<CachedIcebergFooter>> {
        let path = local_iceberg_path(raw);
        let key = if path.is_absolute() {
            path.to_string_lossy().into_owned()
        } else {
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), raw)
        };
        self.footer_cache.read().get(&key)
    }

    /// Live data-file rows bound the surviving rows even when the snapshot has deletes.
    /// Use complete manifest-list counts or the already loaded files without opening objects.
    fn manifest_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        let from_list = self
            .data_manifest_indices
            .iter()
            .try_fold(0_u64, |sum, &idx| {
                let manifest = &self.manifest_list[idx];
                sum.checked_add(u64::try_from(manifest.added_rows_count?).ok()?)?
                    .checked_add(u64::try_from(manifest.existing_rows_count?).ok()?)
            });
        if let Some(limit) = from_list {
            return Some(goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            });
        }
        let guard = self.all_data_files.read();
        guard
            .as_ref()
            .and_then(|files| {
                files.iter().try_fold(0_u64, |n, f| {
                    n.checked_add(u64::try_from(f.record_count).ok()?)
                })
            })
            .map(|limit| goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergDataFiles,
            })
    }

    pub(crate) fn manifest_column_stats<'a>(
        &self,
        index: usize,
        files: impl Iterator<Item = &'a DataFileEntry>,
    ) -> Option<goose_ir::ColumnStatistics> {
        // File bounds use the stored type. Evolved and subset scans cannot inherit them.
        if self.all_schemas.len() != 1 || self.allowed_keys.is_some() {
            return None;
        }
        let field = self.ice_fields.get(index)?;
        if matches!(
            field.id,
            crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID
                | crate::iceberg::writer::POS_DELETE_POS_FIELD_ID
        ) {
            return None;
        }
        let ty = &self.schema.field(index).data_type;
        let decode = |bytes: &Vec<u8>| {
            if let Some(bits) = ty.integer_bits()
                && bytes.len() != (bits / 8) as usize
            {
                return None;
            }
            field.decode_bound(bytes, ty)
        };
        crate::stats::planning_stats(files.map(|file| {
            let min = file.lower_bounds.get(&field.id).and_then(decode);
            let max = file.upper_bounds.get(&field.id).and_then(decode);
            let nulls = file.null_value_counts.get(&field.id).copied();
            let nans = file.nan_value_counts.get(&field.id).copied();
            // Reject inconsistent metrics before aggregation could hide a reversed
            // pair or mistake an integer file for an all-NaN file.
            if ty.is_integer()
                && (min
                    .as_ref()
                    .zip(max.as_ref())
                    .is_some_and(|(lo, hi)| lo > hi)
                    || nulls.is_some_and(|n| !(0..=file.record_count).contains(&n))
                    || nans.is_some_and(|n| n != 0))
            {
                return None;
            }
            Some((
                u64::try_from(file.record_count).ok()?,
                ColumnStats {
                    min,
                    max,
                    nan_count: nans.and_then(|n| u64::try_from(n).ok()),
                    null_count: nulls.and_then(|n| u64::try_from(n).ok()),
                },
            ))
        }))
    }
}

impl TableSource for IcebergTableSource {
    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        if self.store.is_some() {
            crate::parquet_reader::arm_parquet_prefetch(morsels);
        }
        for morsel in morsels {
            if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
                goose
                    .file
                    .source
                    .arm_morsels(std::slice::from_ref(&goose.inner));
            }
        }
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            goose.file.source.release_morsel(&goose.inner);
        }
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn host_page_cache(&self) -> bool {
        self.store
            .as_ref()
            .is_none_or(|store| store.supports_local_replay())
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        morsel::parquet_integer_bounds(split, output)
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        if let Some(goose) = split
            .downcast_custom::<IcebergGooseMorsel>()
            .filter(|goose| goose.adapt.is_none())
        {
            return goose.file.source.scan_tail_rows(&goose.inner);
        }
        ParquetTail::new(split).map_or(0, |tail| tail.rows)
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let Some(goose) = split
            .downcast_custom::<IcebergGooseMorsel>()
            .filter(|goose| goose.adapt.is_none())
        else {
            return ParquetTail::new(split).map_or(Ok(None), |tail| tail.split(self, grain));
        };
        let Some((left, right)) = goose.file.source.split_scan_tail(&goose.inner, grain)? else {
            return Ok(None);
        };
        let wrap = |inner| {
            IoMorsel::custom(IcebergGooseMorsel {
                inner,
                ..goose.clone()
            })
        };
        Ok(Some((wrap(left), wrap(right))))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<crate::table_source::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        use crate::stage_scan::IcebergStageDataEntry;
        use crate::stage_scan::IcebergStageScan;
        use crate::stage_scan::IoStageScanPayload;
        use crate::stage_scan::WireTrackedFile;
        use crate::stage_scan::encode_io_stage_scan;

        self.prefetch_staged_manifests_and_footers(filters, false, true, false, None)?;
        let (surviving_manifests, mut stats) = self.prune_data_manifests(filters, false, None)?;
        let PrunedManifestScan {
            surviving: surviving_data,
            legacy_pos_deletes,
            legacy_eq_deletes,
        } = self.collect_surviving_data_entries(&surviving_manifests, filters, None, &mut stats)?;

        let mut applicable_pos_deletes: Vec<WireTrackedFile> = Vec::new();
        let mut applicable_eq_deletes: Vec<WireTrackedFile> = Vec::new();

        if !surviving_data.is_empty() {
            let (candidate_pos, candidate_eq) =
                self.collect_candidate_deletes(&legacy_pos_deletes, &legacy_eq_deletes, filters)?;

            let surviving_refs: Vec<(String, &TrackedFile)> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.clone(), entry.tracked))
                .collect();
            let data_index = deletes::SurvivingDataIndex::new(&surviving_refs);
            let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.as_str(), entry.tracked))
                .collect();

            for delete in &candidate_pos {
                let applies = if let Some(target) = delete.file.referenced_data_file.as_deref() {
                    let target_key = self.data_file_key(target);
                    live_by_key
                        .get(target_key.as_str())
                        .is_some_and(|data| pos_delete_applies(delete, data))
                } else {
                    data_index.any_pos_delete_applies(delete, None)
                };
                if applies {
                    self.resolve_checked_location(&delete.file.file_path)?;
                    applicable_pos_deletes.push(WireTrackedFile::from(delete));
                }
            }

            for delete in &candidate_eq {
                if data_index.any_eq_delete_applies(delete, &self.partition_specs) {
                    self.resolve_checked_location(&delete.file.file_path)?;
                    applicable_eq_deletes.push(WireTrackedFile::from(delete));
                }
            }
        }

        let name_mapping = self.name_mapping.as_ref().map(|map| {
            let mut entries: Vec<(String, i32)> =
                map.iter().map(|(k, &v)| (k.clone(), v)).collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries
        });

        let mut partition_specs: Vec<(i32, PartitionSpec)> = self
            .partition_specs
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        partition_specs.sort_by_key(|(k, _)| *k);

        let mut wire_data = Vec::with_capacity(surviving_data.len());
        for entry in &surviving_data {
            self.resolve_checked_location(&entry.tracked.file.file_path)?;
            wire_data.push(IcebergStageDataEntry {
                tracked: WireTrackedFile::from(entry.tracked),
                first_row_id: entry.lineage.0,
                sequence_number: entry.lineage.1,
            });
        }

        let scan = IcebergStageScan {
            table_dir: self.table_dir.to_string_lossy().into_owned(),
            table_location: self.table_location.clone(),
            format_version: self.format_version,
            current_snapshot_id: self.current_snapshot_id,
            next_row_id: self.next_row_id,
            ice_fields: self.ice_fields.clone(),
            all_schemas: self.all_schemas.clone(),
            name_mapping,
            default_spec_id: self.default_spec_id,
            partition_specs,
            surviving_data: wire_data,
            applicable_pos_deletes,
            applicable_eq_deletes,
            pre_pruned_files: stats.pruned_files,
            file_counts_incomplete: stats.file_counts_incomplete,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Iceberg(scan),
            &[],
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        if let Some(sz) = self
            .active_snapshot_summary
            .get("total-files-size")
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(sz);
        }
        if self.data_manifest_indices.is_empty() {
            return Some(0);
        }
        let guard = self.all_data_files.read();
        guard.as_ref().map(|files| {
            files
                .iter()
                .map(|f| f.file_size_in_bytes.max(0) as u64)
                .fold(0, u64::saturating_add)
        })
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let mut columns =
            projection.map_or_else(|| (0..self.schema.len()).collect(), <[usize]>::to_vec);
        if projection.is_some() && !filters.is_empty() {
            let predicates =
                crate::parquet_reader::collect_table_early_predicates(&self.schema, &[], filters);
            columns.extend(predicates.into_iter().map(|(index, _)| index));
        }
        let mut base_ids = HashSet::new();
        let mut nested_root_ids = Vec::new();
        let multi_schema = self.all_schemas.len() > 1;
        for index in columns {
            let field = self.ice_fields.get(index)?;
            if multi_schema && !field.field_type.is_string() {
                if !nested_root_ids.contains(&field.id) {
                    nested_root_ids.push(field.id);
                }
            } else {
                collect_leaf_ids(field.id, &field.field_type, &mut base_ids)?;
            }
        }
        let resident_eq_deletes = self.resident_eq_deletes(filters)?;

        let mut snapshot_leaves = HashMap::new();
        self.resident_data_bytes(filters, |tracked, origin| {
            let file = &tracked.file;
            if projection.is_none()
                && IcebergDataFormat::of_manifest(&file.file_format)
                    == Some(IcebergDataFormat::Goose)
            {
                return u64::try_from(file.file_size_in_bytes).ok();
            }
            let mut file_ids: Option<HashSet<i32>> = None;
            if !nested_root_ids.is_empty() {
                // Execution maps a projected nested root to all of its physical leaves in
                // the file, including subfields dropped in later schemas.
                let orig_schema = self.snapshot_schema(origin.snapshot_id?)?;
                let ids = file_ids.get_or_insert_with(|| base_ids.clone());
                for &root_id in &nested_root_ids {
                    if let Some(orig_field) = orig_schema.fields.iter().find(|f| f.id == root_id) {
                        collect_leaf_ids(orig_field.id, &orig_field.field_type, ids)?;
                    }
                }
            }
            if !resident_eq_deletes.is_empty() {
                let mut add_matching = |slice: &[TrackedFile]| {
                    let start =
                        slice.partition_point(|d| d.sequence_number <= tracked.sequence_number);
                    for delete in &slice[start..] {
                        if eq_delete_applies(delete, tracked, &self.partition_specs) {
                            let ids = file_ids.get_or_insert_with(|| base_ids.clone());
                            ids.extend(delete.file.equality_ids.iter().copied());
                        }
                    }
                };
                add_matching(&resident_eq_deletes.global);
                if !resident_eq_deletes.by_spec_partition.is_empty() {
                    let key =
                        deletes::partition_bucket_key(tracked.spec_id, &tracked.file.partition);
                    if let Some(bucket) = resident_eq_deletes.by_spec_partition.get(&key) {
                        add_matching(bucket);
                    }
                }
            }
            let ids = file_ids.as_ref().unwrap_or(&base_ids);
            ids.iter().try_fold(0u64, |bytes, id| {
                if let Some(&size) = file.column_sizes.get(id) {
                    return bytes.checked_add(u64::try_from(size).ok()?);
                }
                // Missing metrics are not evidence of absence. Only the file's original
                // schema can establish that this leaf was added later.
                let snapshot = origin.snapshot_id?;
                let leaves = snapshot_leaves
                    .entry(snapshot)
                    .or_insert_with(|| self.snapshot_leaf_ids(snapshot))
                    .as_ref()?;
                (!leaves.contains(id)
                    && !file.value_counts.contains_key(id)
                    && !file.null_value_counts.contains_key(id)
                    && !file.lower_bounds.contains_key(id)
                    && !file.upper_bounds.contains_key(id))
                .then_some(bytes)
            })
        })
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        let field = self.schema.fields.get(index)?;
        if !field.data_type.is_variable_width() {
            return self
                .estimated_row_count()?
                .costing_value()
                .checked_mul(field.data_type.nominal_byte_width() as u64);
        }
        if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
            return None;
        }
        let projected = self.schema.project(&[index]).ok()?;
        let ice_field = std::slice::from_ref(self.ice_fields.get(index)?);
        self.resident_data_bytes(&[], |tracked, origin| {
            let footer = self.resident_footer(&tracked.file.file_path)?;
            let meta = &footer.metadata;
            let (mapping, _) = evolution::build_file_column_mapping(
                meta,
                &projected,
                ice_field,
                self.name_mapping.as_deref(),
                &tracked.file,
                self.partition_specs.get(&tracked.spec_id),
                origin.lineage,
            )
            .ok()?;
            let rows = u64::try_from(meta.file_metadata().num_rows()).ok()?;
            let slots = rows.checked_mul(16)?;
            let leaf = match mapping.first()? {
                FileColumnSource::Direct { file_col_idx } => *file_col_idx,
                FileColumnSource::Constant(ScalarValue::Null(_)) => return Some(slots),
                FileColumnSource::Constant(ScalarValue::Utf8(s)) => {
                    return slots.checked_add(rows.checked_mul(s.len() as u64)?);
                }
                FileColumnSource::Constant(ScalarValue::Binary(b)) => {
                    return slots.checked_add(rows.checked_mul(b.len() as u64)?);
                }
                _ => return None,
            };
            meta.row_groups().iter().try_fold(slots, |bytes, group| {
                let payload = group.column(leaf).unencoded_byte_array_data_bytes()?;
                bytes.checked_add(u64::try_from(payload).ok()?)
            })
        })
    }

    fn prepare_statistics(&self) -> exn::Result<(), IoError> {
        if let Some(statistics) = &self.statistics {
            statistics.prepare(self)?;
        }
        Ok(())
    }

    fn planned_file_pruning(
        &self,
        filters: &[Expr],
    ) -> exn::Result<Option<PlannedFilePruning>, IoError> {
        self.manifest_file_pruning(filters)
    }

    fn ignored_statistics(&self) -> &[&'static str] {
        self.statistics
            .as_ref()
            .and_then(|s| s.get())
            .map_or(&[], |s| s.ignored.as_slice())
    }

    fn statistics_version(&self) -> Option<String> {
        let mut fp = crate::stats::StatsFingerprint::new("iceberg");
        if let Some(uuid) = &self.table_uuid {
            fp.u64(1);
            fp.str(uuid);
        } else {
            fp.u64(0);
        }
        fp.str(&self.table_location);
        fp.opt_i64(self.current_snapshot_id);
        if let Some(allowed) = &self.allowed_keys {
            let mut sorted: Vec<&str> = allowed.iter().map(String::as_str).collect();
            sorted.sort_unstable();
            fp.u64(sorted.len() as u64);
            for key in sorted {
                fp.str(key);
            }
        } else {
            fp.u64(0);
        }
        Some(fp.finish("iceberg"))
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let field = self.ice_fields.get(self.schema.index_of(name)?)?;
        let prepared = self.statistics.as_ref().and_then(|s| s.get());
        prepared
            .and_then(|s| s.distinct_counts.get(&field.id).copied())
            .or_else(|| self.column_stats(name)?.distinct_count)
    }

    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        // Only full snapshot sources have a statistics handle. A staged scan
        // may already have dropped entire manifests based on a pushed filter.
        self.statistics.as_ref()?;
        // Preparation covers a sole live data manifest. Otherwise only the cache
        // populated by try_data_files covers every manifest. Both aggregate by
        // field ID in a single schema. Position and equality deletes only remove rows.
        let index = self.schema.index_of(name)?;
        let field = self.ice_fields.get(index)?;
        if !self.schema.field(index).data_type.is_integer()
            || self.id_to_col_idx.get(&field.id) != Some(&index)
            || self.id_to_col_idx.len() != self.ice_fields.len()
            || self
                .ice_fields
                .iter()
                .filter(|f| f.name == field.name)
                .count()
                != 1
        {
            return None;
        }
        let stats = self.column_stats(name)?;
        let lo = stats.min_value?.as_integer()?;
        let hi = stats.max_value?.as_integer()?;
        (lo <= hi).then_some((lo, hi))
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        let prepared = self.statistics.as_ref().and_then(|s| s.get());
        let mut column = prepared
            .and_then(|s| s.bounds.get(&index).cloned())
            .or_else(|| {
                let files = self.all_data_files.read();
                self.manifest_column_stats(index, files.as_ref()?.iter())
            })?;
        if let Some(ndv) =
            prepared.and_then(|s| s.distinct_counts.get(&self.ice_fields.get(index)?.id))
        {
            column.distinct_count = Some(*ndv);
        }
        Some(column)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        if let Some(rc) = self
            .active_snapshot_summary
            .get("total-records")
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(goose_ir::stats::Estimate::Upper {
                limit: rc,
                source: goose_ir::stats::Provenance::IcebergSummary,
            });
        }
        self.manifest_row_count()
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.manifest_row_count()?.upper_bound()
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        parquet_supports_exact_filter(&self.schema, expr)
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        parquet_supports_exact_runtime_filter(&self.schema, rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        true
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_scan(
            req.projection,
            req.filters,
            req.runtime_filters,
            req.morsel_size,
            req.drivers.unwrap_or(usize::MAX),
            None,
        )
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    /// Local Parquet and `.goose` data files opened by planning share one set of driver rings.
    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        if self.store.is_some() {
            return Vec::new();
        }
        let footers: Vec<Arc<CachedIcebergFooter>> = self
            .footer_cache
            .read()
            .live()
            .map(|(_, footer)| footer)
            .collect();
        let goose_files: Vec<Arc<GooseDataFile>> = self
            .goose_cache
            .read()
            .live()
            .map(|(_, file)| file)
            .collect();
        let local_files = footers
            .iter()
            .filter_map(|footer| footer.local.as_ref())
            .chain(goose_files.iter().filter_map(|f| f.source.local_file()));
        LocalUringDriver::acquire_for_files(local_files, num_drivers)
            .into_iter()
            .map(|driver| {
                Box::new(local_prefetch::IcebergLocalPrefetcher { driver })
                    as Box<dyn goose_vector::LocalScanPrefetcher>
            })
            .collect()
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            let inner =
                goose
                    .file
                    .source
                    .open_morsel_cursor(&goose.inner, batch_size, max_window_bytes)?;
            return Ok(goose_file::wrap_adapted_goose_cursor(goose, inner));
        }
        if let Some(adapted) = morsel.downcast_custom::<IcebergAdaptedMorsel>() {
            return Ok(Some(Box::new(morsel::AdaptedIcebergCursor::new(
                adapted,
                batch_size,
                max_window_bytes,
            ))));
        }
        crate::parquet_reader::cursor::open_parquet_or_hive_cursor(
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        if let Some(adapted) = morsel.downcast_custom::<IcebergAdaptedMorsel>() {
            return stream_adapted_iceberg_morsel(adapted, batch_size, max_window_bytes, on_batch);
        }
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            return goose_file::stream_goose_morsel(goose, batch_size, max_window_bytes, on_batch);
        }
        crate::parquet_reader::stream_parquet_or_hive(
            morsel,
            batch_size,
            max_window_bytes,
            on_batch,
        )
    }

    /// Lists the surviving data files from their manifests, before any is opened. Every
    /// worker of a stage holds the same snapshot and shared filters, so each derives the same
    /// listing: manifest paths with the lengths the manifests record.
    fn plan_worker_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &req.runtime_filters[..shared_filters.min(req.runtime_filters.len())];
        let (zone_filters, has_empty_rf) = self.zone_filters(req.filters, shared);
        if has_empty_rf {
            return Ok(None);
        }
        self.prefetch_staged_manifests_and_footers(&zone_filters, false, false, false, None)?;
        let (manifests, mut listed) = self.prune_data_manifests(&zone_filters, false, None)?;
        let surviving = self
            .collect_surviving_data_entries(&manifests, &zone_filters, None, &mut listed)?
            .surviving;
        let files: Vec<(&str, u64)> = surviving
            .iter()
            .map(|entry| {
                let file = &entry.tracked.file;
                let bytes = u64::try_from(file.file_size_in_bytes).unwrap_or(0);
                (file.file_path.as_str(), bytes)
            })
            .collect();
        if files.is_empty() {
            return Ok(None);
        }
        let Some(owners) = assign(&files).filter(|owners| owners.len() == files.len()) else {
            return Ok(None);
        };
        let owned: HashSet<String> = files
            .iter()
            .zip(&owners)
            .filter(|&(_, &own)| own)
            .map(|(&(name, _), _)| name.to_owned())
            .collect();
        let (morsels, mut stats) = self.plan_scan(
            req.projection,
            req.filters,
            req.runtime_filters,
            req.morsel_size,
            req.drivers.unwrap_or(usize::MAX),
            Some(&owned),
        )?;
        // Each worker counted its owned files. Charge shared exclusions once, even
        // if the first listed file was itself rejected by its owner's local filter.
        if owners[0] {
            stats.total_files += listed.pruned_files;
            stats.pruned_files += listed.pruned_files;
            stats.file_counts_incomplete |= listed.file_counts_incomplete;
        }
        Ok(Some((morsels, stats)))
    }
}

fn derive_local_table_dir(meta_path: &Path, metadata_location: &str) -> PathBuf {
    let loc_path = local_iceberg_path(metadata_location);
    if !crate::is_remote_uri(metadata_location) && loc_path.exists() {
        loc_path
    } else {
        meta_path
            .parent()
            .and_then(|p| {
                if p.file_name().and_then(|n| n.to_str()) == Some("metadata") {
                    p.parent()
                } else {
                    Some(p)
                }
            })
            .unwrap_or(meta_path)
            .to_path_buf()
    }
}

pub(crate) fn pos_delete_applies(delete: &TrackedFile, data: &TrackedFile) -> bool {
    data.sequence_number <= delete.sequence_number
        && data.spec_id == delete.spec_id
        && (delete.legacy_mixed_manifest
            || same_partition(&data.file.partition, &delete.file.partition))
}

pub(crate) fn eq_delete_applies(
    delete: &TrackedFile,
    data: &TrackedFile,
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> bool {
    // Per Iceberg spec: equality deletes apply strictly to older data files (`data.seq <
    // delete.seq`).
    if data.sequence_number >= delete.sequence_number {
        return false;
    }
    // A spec whose fields all use the `void` transform records no partition, so its deletes
    // are global just like those of a spec without fields.
    let delete_unpartitioned = partition_specs.get(&delete.spec_id).is_none_or(|spec| {
        spec.fields
            .iter()
            .all(|field| field.transform.eq_ignore_ascii_case("void"))
    });
    if delete_unpartitioned {
        return true;
    }
    data.spec_id == delete.spec_id && same_partition(&data.file.partition, &delete.file.partition)
}

/// Manifests written before and after a source column's type promotion record the same
/// partition value in the old and the promoted type. Compare those values in the wider type.
fn same_partition(
    a: &HashMap<String, Option<ScalarValue>>,
    b: &HashMap<String, Option<ScalarValue>>,
) -> bool {
    use deletes::CanonicalPartitionValue as PartitionValue;
    a.len() == b.len()
        && a.iter().all(|(name, x)| {
            b.get(name).is_some_and(|y| match x {
                Some(
                    ScalarValue::Int32(_)
                    | ScalarValue::Int64(_)
                    | ScalarValue::Float32(_)
                    | ScalarValue::Float64(_),
                ) => PartitionValue::from_opt_scalar(x) == PartitionValue::from_opt_scalar(y),
                _ => x == y,
            })
        })
}

pub(crate) fn data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> PathBuf {
    let path = resolve_iceberg_path_with_location(table_dir, table_location, location);
    path.canonicalize().unwrap_or(path)
}

pub(crate) fn normalize_data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> String {
    let resolved = resolve_iceberg_location(table_dir, table_location, location);
    if crate::is_remote_uri(&resolved) {
        return resolved;
    }
    let path = PathBuf::from(&resolved);
    path.canonicalize()
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

/// Resolved directories of one table source's local data files. Resolving a path walks each
/// of its components; a file that is not a symbolic link resolves to its resolved directory
/// joined with its name, so a scan resolves each directory once and checks each file once.
#[derive(Default)]
struct ResolvedDirs(RwLock<HashMap<PathBuf, Option<PathBuf>>>);

impl ResolvedDirs {
    /// The resolved form of an absolute `path` whose last component is an existing entry
    /// other than a symbolic link, or `None` when only a full resolution decides it.
    fn resolve(&self, path: &Path) -> Option<PathBuf> {
        let (dir, name) = (path.parent()?, path.file_name()?);
        if !path.is_absolute()
            || std::fs::symlink_metadata(path)
                .ok()?
                .file_type()
                .is_symlink()
        {
            return None;
        }
        let cached = self.0.read().get(dir).cloned();
        let resolved = match cached {
            Some(resolved) => resolved,
            None => {
                let resolved = dir.canonicalize().ok();
                self.0.write().insert(dir.to_path_buf(), resolved.clone());
                resolved
            }
        };
        Some(resolved?.join(name))
    }
}

impl IcebergTableSource {
    /// [`normalize_data_file_key`] of `location`, resolving each directory once per source.
    fn data_file_key(&self, location: &str) -> String {
        let resolved =
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), location);
        if crate::is_remote_uri(&resolved) {
            return resolved;
        }
        let path = PathBuf::from(&resolved);
        self.resolved_dirs
            .resolve(&path)
            .unwrap_or_else(|| path.canonicalize().unwrap_or(path))
            .to_string_lossy()
            .into_owned()
    }
}
