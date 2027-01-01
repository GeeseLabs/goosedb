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

mod batch_adapter;
mod cache;
mod costing;
pub(crate) mod deletes;
pub(crate) mod diff;
pub(crate) mod evolution;
pub(crate) mod goose_file;
mod morsel;
pub(crate) mod open;
pub(crate) mod partition;
mod planning;
mod prefetch;
mod pruning;
mod stage;
mod statistics;
pub(crate) mod variant_evolution;

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use cache::BoundedWeakCache;
use deletes::LazyDeleteCache;
use goose_file::GooseDataFile;
use goose_file::GooseFileCache;
use goose_file::IcebergGooseMorsel;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
#[cfg(feature = "test-utils")]
use goose_ir::plan::IcebergTemporalType;
use goose_vector::RowVector;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::source::PlannedFilePruning;
use goose_vector::source::TableStorage;
pub use morsel::IcebergAdaptedMorsel;
use morsel::ParquetTail;
use morsel::stream_adapted_iceberg_morsel;
use parking_lot::RwLock;
#[cfg(feature = "test-utils")]
use parquet::basic::LogicalType;
#[cfg(feature = "test-utils")]
use parquet::basic::TimeUnit;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::Length;
use parquet::file::reader::RowGroupReader;
use parquet::file::reader::SerializedFileReader;
use pruning::PrunedManifestScan;
use pruning::ResolvedDirs;
use pruning::SurvivingDataEntry;
pub(crate) use pruning::data_file_key;
pub(crate) use pruning::eq_delete_applies;
pub(crate) use pruning::normalize_data_file_key;
pub(crate) use pruning::pos_delete_applies;

use crate::CachedChunkReader;
use crate::CachedObjectReader;
use crate::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::PartitionSpecExt;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::local_scan::LocalUringDriver;
use crate::object_store::ObjectStore;
use crate::parquet_reader::metadata::load_parquet_metadata_and_tail_with_len;
use crate::parquet_reader::page_index::PageIndexCache;
use crate::parquet_reader::parquet_supports_exact_filter;
use crate::parquet_reader::parquet_supports_exact_runtime_filter;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::pread::PreadFile;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

#[derive(Clone)]
pub(crate) enum IcebergParquetReader {
    Local(Arc<SerializedFileReader<PreadFile>>),
    Store(Arc<SerializedFileReader<CachedChunkReader>>),
}

impl IcebergParquetReader {
    pub(crate) fn get_row_group(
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
        pub file: crate::iceberg::manifest::DataFileEntry,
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
    let added = usize::try_from(manifest.added_files_count?).ok()?;
    let existing = usize::try_from(manifest.existing_files_count?).ok()?;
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
struct ParquetFooterCache(BoundedWeakCache<String, CachedIcebergFooter>);

impl Default for ParquetFooterCache {
    fn default() -> Self {
        Self(BoundedWeakCache::new(
            RESIDENT_PARQUET_FOOTERS,
            MAX_FOOTER_CACHE_BYTES,
        ))
    }
}

impl ParquetFooterCache {
    fn get(&self, key: &str) -> Option<Arc<CachedIcebergFooter>> {
        self.0.get(key)
    }

    fn live(&self) -> impl Iterator<Item = (&String, Arc<CachedIcebergFooter>)> {
        self.0.live()
    }

    #[cfg(feature = "test-utils")]
    fn len(&self) -> usize {
        self.0.live_len()
    }

    fn insert(
        &mut self,
        key: String,
        footer: Arc<CachedIcebergFooter>,
    ) -> (Arc<CachedIcebergFooter>, bool) {
        let bytes = footer.estimated_bytes();
        self.0.insert(key, footer, bytes)
    }
}

pub struct IcebergTableSource {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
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
    current_schema_id: i32,
    current_snapshot_id: Option<i64>,
    active_snapshot_id: Option<i64>,
    pub(crate) snapshots: Vec<IcebergSnapshot>,
    pub(crate) active_snapshot_summary: goose_iceberg_spec::Summary,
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
        let mut options = crate::iceberg::metadata::read_write_options(&self.properties)?;
        options.iceberg_temporal_columns =
            crate::iceberg::metadata::temporal_columns(&self.ice_fields);
        options.iceberg_base_spec = Some(Box::new(goose_ir::IcebergBaseSpec {
            spec_id: spec.spec_id,
            table_uuid: uuid.clone(),
        }));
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

    pub(crate) fn with_table_metadata(
        mut self,
        properties: HashMap<String, String>,
        table_uuid: Option<String>,
    ) -> Self {
        self.properties = properties;
        self.table_uuid = table_uuid.map(String::into_boxed_str);
        self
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
            self.ice_fields
                .push(IcebergField::new(id, name, ice_ty, !nullable));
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
        self.prefetch_staged_manifests_and_footers(
            &[],
            false,
            false,
            false,
            None,
            &self.object_store_opts,
        )?;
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

    pub fn current_schema_id(&self) -> i32 {
        self.current_schema_id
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
            let sequence_number =
                crate::iceberg::manifest::effective_entry_sequence_number(&entry, manifest);
            let tracked = TrackedFile {
                file: entry.data_file,
                spec_id: manifest.partition_spec_id,
                sequence_number,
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

    pub(crate) fn open_parquet_reader(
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
}

fn iceberg_prefetch_ticket(
    morsel: &IoMorsel,
) -> Option<&Arc<crate::parquet_reader::prefetch::PrefetchMorselTicket>> {
    crate::parquet_reader::parquet_prefetch_ticket(morsel).or_else(|| {
        morsel
            .downcast_custom::<IcebergGooseMorsel>()
            .and_then(|goose| crate::goose_db::scan::goose_prefetch_ticket(&goose.inner))
    })
}

impl TableSource for IcebergTableSource {
    fn snapshot_metadata_location(&self) -> Option<&str> {
        self.metadata_location()
    }

    fn storage(&self) -> TableStorage<'_> {
        TableStorage::Iceberg {
            location: self.table_location(),
            metadata_location: self.metadata_location(),
            active_snapshot_id: self.active_snapshot_id(),
            current_snapshot_id: self.current_snapshot_id(),
            format_version: self.format_version(),
        }
    }

    fn partition_columns(&self) -> Vec<String> {
        self.partition_columns()
    }

    fn append_options(&self) -> exn::Result<Option<goose_ir::SinkOptions>, IoError> {
        self.writable_options()
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        crate::parquet_reader::arm_prefetch_tickets(morsels, iceberg_prefetch_ticket);
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<goose_vector::SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        if crate::parquet_reader::plan_prefetch_tickets(
            morsels,
            skip,
            cancelled,
            iceberg_prefetch_ticket,
        ) {
            crate::parquet_reader::arm_prefetch_tickets(morsels, iceberg_prefetch_ticket);
        }
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        if let Some(goose) = split
            .downcast_custom::<IcebergGooseMorsel>()
            .filter(|goose| goose.adapt.is_none())
        {
            return goose
                .file
                .source
                .split_sort_bounds(&goose.inner, output, reserve);
        }
        morsel::parquet_sort_bounds(split, output, reserve)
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
        self.encode_stage_source_impl(filters)
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.estimated_size_bytes_impl()
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        self.estimated_scan_input_bytes_impl(projection, filters)
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.estimated_decoded_column_bytes_impl(index)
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
        let mut fp = crate::table_source::StatsFingerprint::new("iceberg");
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
        self.plan_scan(req, None)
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
                Box::new(prefetch::IcebergLocalPrefetcher { driver })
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
            return Ok(Some(morsel::open_adapted_iceberg_cursor(
                adapted,
                batch_size,
                max_window_bytes,
            )));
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
        let scan_opts = self
            .object_store_opts
            .with_prefetch_limit(req.prefetch_limit);
        self.prefetch_staged_manifests_and_footers(
            &zone_filters,
            false,
            false,
            false,
            None,
            &scan_opts,
        )?;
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
        let (morsels, mut stats) = self.plan_scan(req, Some(&owned))?;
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
