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

mod aggregates;
mod alignment;
pub(crate) mod cursor;
mod local_snapshot;
pub(crate) mod metadata;
pub(crate) mod morsel;
pub(crate) mod page_index;
pub(crate) mod planning;
pub(crate) mod prefetch;
mod stats;
mod table_source;

use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

pub(crate) use alignment::BatchFilters;
pub(crate) use alignment::ParquetAlignment;
use alignment::ParquetLocalPrefetcher;
pub(crate) use alignment::ParquetMorselPlan;
use alignment::align_parquet_batch;
pub(crate) use alignment::arm_parquet_prefetch;
pub(crate) use alignment::indexed_morsel;
pub(crate) use alignment::indexed_morsel_parts;
use alignment::merged_type;
pub(crate) use alignment::open_parquet_morsel_cursor;
pub(crate) use alignment::open_scan_cursor;
pub(crate) use alignment::parallel_row_group_threshold;
pub(crate) use alignment::plan_parquet_prefetch;
pub(crate) use alignment::prefetch_parquet_morsel;
pub(crate) use alignment::read_parquet_morsel_streaming;
use alignment::requested_columns;
pub(crate) use alignment::row_group_stride;
pub(crate) use alignment::stream_parquet_or_hive;
use alignment::tail_morsel;
use alignment::unify_file_schemas;
use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_parquet::filter;
use goose_parquet::schema::is_direct_fixed_storage;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
pub use stats::ColumnEstimates;

pub(crate) use self::filter::collect_table_early_predicates;
pub(crate) use self::filter::parquet_supports_exact_filter;
pub(crate) use self::filter::parquet_supports_exact_runtime_filter;
pub(crate) use self::local_snapshot::Snapshots;
use self::metadata::build_cached_parquet_file;
pub(crate) use self::metadata::extract_rg_col_stats_with_order;
pub(crate) use self::metadata::map_parquet_type;
pub use self::metadata::read_parquet_schema;
pub(crate) use self::metadata::rg_compressed_bytes;
pub(crate) use self::metadata::row_group_rows;
pub(crate) use self::morsel::decode_rg_column_slice;
pub(crate) use self::morsel::stream_planned_parquet_morsel;
use self::page_index::PageIndexCache;
#[cfg(feature = "test-utils")]
use self::page_index::PageIndexProbeState;
#[cfg(feature = "test-utils")]
use self::page_index::PageScanPlan;
use self::prefetch::ObjectStoreScanOptions;
use crate::IoError;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::detect_partition_encoding;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::contains_glob;
use crate::glob_hive::discover_hive_partitions;
use crate::glob_hive::discover_hive_partitions_full;
use crate::glob_hive::expand_with_listed_sizes;
use crate::glob_hive::parse_hive_value_for_type;
use crate::object_store::ObjectStore;
use crate::object_store::memory::MemoryBytesStore;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::stage_scan::ParquetStageScan;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

#[derive(Clone)]
pub struct CachedParquetFile {
    pub path: PathBuf,
    pub key: String,
    pub pread: Option<PreadFile>,
    pub metadata: Arc<ParquetMetaData>,
    pub footer_bytes: Option<bytes::Bytes>,
    pub(crate) tail_bytes: Option<bytes::Bytes>,
    pub(crate) index_cache: Arc<PageIndexCache>,
    arrow_cache: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub(crate) stats_types: Arc<[DataType]>,
    pub(crate) col_rg_stats: Arc<[OnceLock<Vec<Option<ColumnStats>>>]>,
    pub(crate) file_schema: Schema,
    /// Leaf-aligned schema for `PageIndex` decoding when the file contains nested columns
    /// (top-level ordinals differ from physical leaf indices).
    pub(crate) leaf_schema: Option<Schema>,
    pub(crate) col_map: Vec<Option<usize>>,
    root_leaf_ranges: Vec<Range<usize>>,
    unsupported: Vec<Option<IoError>>,
    /// Statistics exactness flags read from the footer bytes `metadata` was decoded from.
    exactness: Option<Arc<goose_parquet::endpoints::FooterExactness>>,
    pub total_rows: u64,
    pub file_size: u64,
    pub(crate) file_version: Option<u64>,
}

fn initial_revision(files: &[CachedParquetFile]) -> Option<crate::object_store::FileStamps> {
    let mut stamps = Vec::with_capacity(files.len());
    for file in files {
        let version = file.file_version?;
        stamps.push((file.key.clone(), file.file_size, version));
    }
    Some(stamps.into())
}

/// Polled during long metadata work; its error ends the work and is returned.
pub(crate) type Interrupt<'a> = &'a (dyn Fn() -> exn::Result<(), IoError> + Sync);

/// The [`Interrupt`] of work that nothing cancels.
pub(crate) fn uninterrupted() -> exn::Result<(), IoError> {
    Ok(())
}

/// Advance before pruning so every delete mask uses physical file positions.
pub(crate) fn row_group_span(
    group: &RowGroupMetaData,
    offset: &mut u64,
) -> exn::Result<(u64, usize), IoError> {
    let rows = row_group_rows(group)?;
    let start = *offset;
    *offset = start
        .checked_add(rows as u64)
        .ok_or_else(|| IoError::data_corruption("Parquet row group offset overflow"))?;
    Ok((start, rows))
}

impl CachedParquetFile {
    pub(crate) fn column_rg_stats(&self, col: usize) -> Option<&[Option<ColumnStats>]> {
        let slot = self.col_rg_stats.get(col)?;
        let stats = slot.get_or_init(|| {
            let num_rgs = self.metadata.num_row_groups();
            let Some(root) = self.col_map.get(col).copied().flatten() else {
                return vec![None; num_rgs];
            };
            let expected_type = &self.stats_types[col];
            if self.file_schema.field(root).data_type != *expected_type
                || self.unsupported[root].is_some()
            {
                return vec![None; num_rgs];
            }
            let leaves = &self.root_leaf_ranges[root];
            if leaves.len() != 1 {
                return vec![None; num_rgs];
            }
            let leaf = leaves.start;
            let order = Some(self.metadata.file_metadata().column_order(leaf));
            self.metadata
                .row_groups()
                .iter()
                .map(|rg| metadata::extract_rg_col_stats_with_order(rg, leaf, expected_type, order))
                .collect()
        });
        Some(stats.as_slice())
    }

    #[inline]
    pub(crate) fn rg_col_stats(&self, rg_idx: usize, col: usize) -> Option<&ColumnStats> {
        self.column_rg_stats(col)?.get(rg_idx)?.as_ref()
    }

    fn resident_object(&self) -> Option<&bytes::Bytes> {
        self.tail_bytes
            .as_ref()
            .filter(|tail| tail.len() as u64 == self.file_size)
    }

    pub(super) fn is_identity(&self, schema: &Schema) -> bool {
        self.col_map.len() == self.file_schema.len()
            && self
                .col_map
                .iter()
                .enumerate()
                .all(|(i, col)| *col == Some(i))
            && self.file_schema == *schema
    }

    pub(super) fn validate_selected(
        &self,
        schema: &Schema,
        requested: &[usize],
    ) -> exn::Result<(), IoError> {
        for &col in requested {
            if let Some(file_col) = self.col_map[col] {
                if let Some(error) = &self.unsupported[file_col] {
                    return Err(error.clone().into());
                }
                let expected = schema.field(col);
                let actual = self.file_schema.field(file_col);
                if merged_type(&actual.data_type, &expected.data_type).as_ref()
                    != Some(&expected.data_type)
                {
                    exn::bail!(IoError::data_corruption(format!(
                        "Parquet column '{}' in '{}' has type {:?}, expected {:?}",
                        expected.name,
                        crate::redact_uri(&self.key),
                        actual.data_type,
                        expected.data_type,
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn is_flat_scalar_root(&self, root_col: usize) -> bool {
        let roots = self
            .metadata
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields();
        roots.get(root_col).is_some_and(|r| {
            !r.is_group() && r.get_basic_info().repetition() != parquet::basic::Repetition::REPEATED
        }) && self
            .root_leaf_ranges
            .get(root_col)
            .is_some_and(|r| r.len() == 1)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn plan_pages(
        &self,
        rg_idx: usize,
        projection: &[usize],
        predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
        store: Option<&Arc<dyn ObjectStore>>,
        coalesce: crate::object_store::CoalesceOptions,
        probe: Option<&mut PageIndexProbeState>,
    ) -> exn::Result<Option<Arc<PageScanPlan>>, IoError> {
        if !projection.iter().all(|&c| self.is_flat_scalar_root(c))
            || !predicates.iter().all(|&(c, _)| self.is_flat_scalar_root(c))
        {
            return Ok(None);
        }
        let leaf_projection: Vec<usize> = projection
            .iter()
            .map(|&c| self.root_leaf_ranges[c].start)
            .collect();
        let leaf_predicates: Vec<_> = predicates
            .iter()
            .map(|(col, preds)| (self.root_leaf_ranges[*col].start, preds.clone()))
            .collect();
        self.index_cache.plan_probed(
            &self.into(),
            &self::page_index::PagePlanRequest {
                rg_idx,
                projection: &leaf_projection,
                predicates: Some(&leaf_predicates),
                store,
                coalesce,
            },
            probe,
        )
    }

    /// Drops the predicates that row group `rg_idx`'s statistics prove for every row, so
    /// its page index is read only for a column that can still reject a page.
    fn page_predicates_for_group<'a>(
        &self,
        rg_idx: usize,
        schema: &Schema,
        predicates: &'a [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    ) -> Cow<'a, [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)]> {
        let rg = self.metadata.row_group(rg_idx);
        let file_meta = self.metadata.file_metadata();
        let leaf_of = |root: usize| self.root_leaf_ranges[root].start;
        let tautology = |col: usize, pred: &crate::parquet_decoder::EarlyPredicate| {
            let dt = &schema.field(col).data_type;
            let leaf = leaf_of(col);
            let column = rg.column(leaf);
            let non_null = column.column_descr().max_def_level() == 0
                || column.statistics().and_then(|s| s.null_count_opt()) == Some(0);
            let stats = metadata::extract_rg_col_stats_with_order(
                rg,
                leaf,
                dt,
                Some(file_meta.column_order(leaf)),
            );
            filter::is_rg_tautology(pred, dt, non_null, stats.as_ref())
        };
        if !predicates
            .iter()
            .any(|(col, preds)| preds.iter().any(|pred| tautology(*col, pred)))
        {
            return Cow::Borrowed(predicates);
        }
        Cow::Owned(
            predicates
                .iter()
                .filter_map(|(col, preds)| {
                    let kept = preds
                        .iter()
                        .filter(|pred| !tautology(*col, pred))
                        .cloned()
                        .collect::<Vec<_>>();
                    (!kept.is_empty()).then_some((*col, kept))
                })
                .collect(),
        )
    }

    pub(super) fn projected_bytes(&self, rg: &RowGroupMetaData, file_projection: &[usize]) -> u64 {
        metadata::compressed_leaf_bytes(
            rg,
            file_projection
                .iter()
                .flat_map(|&root| self.root_leaf_ranges[root].clone()),
        )
    }
}

/// Footer bytes that one stage descriptor carries inline. Every worker receives and decodes
/// the descriptor, so the files past this budget ship only their recorded length and row
/// count, and each worker reads just the footers of the files it plans.
const MAX_STAGE_INLINE_FOOTER_BYTES: usize = 8 << 20;

pub struct LazyParquetFile {
    pub path: PathBuf,
    pub key: String,
    /// Object length recorded at planning time, so a deferred footer read needs no size probe.
    pub known_size: Option<u64>,
    /// Footer row count recorded at planning time; bounds rows before the footer loads.
    pub known_rows: Option<u64>,
    pub loaded: OnceLock<CachedParquetFile>,
}

/// Mutually exclusive backing file list for a [`ParquetTableSource`].
pub(crate) enum ParquetFiles {
    Eager(Vec<CachedParquetFile>),
    Lazy(Vec<LazyParquetFile>),
}

impl ParquetFiles {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Eager(files) => files.len(),
            Self::Lazy(files) => files.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn is_lazy(&self) -> bool {
        matches!(self, Self::Lazy(_))
    }

    pub(crate) fn eager_slice(&self) -> &[CachedParquetFile] {
        match self {
            Self::Eager(files) => files,
            Self::Lazy(_) => &[],
        }
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn eager_mut(&mut self) -> &mut Vec<CachedParquetFile> {
        match self {
            Self::Eager(files) => files,
            Self::Lazy(_) => panic!("expected eager Parquet files"),
        }
    }

    pub(crate) fn lazy_slice(&self) -> &[LazyParquetFile] {
        match self {
            Self::Eager(_) => &[],
            Self::Lazy(files) => files,
        }
    }

    pub(crate) fn loaded_at(&self, idx: usize) -> Option<&CachedParquetFile> {
        match self {
            Self::Eager(files) => files.get(idx),
            Self::Lazy(files) => files.get(idx)?.loaded.get(),
        }
    }

    fn clone_files(&self) -> Self {
        match self {
            Self::Eager(files) => Self::Eager(files.clone()),
            Self::Lazy(files) => Self::Lazy(
                files
                    .iter()
                    .map(|lf| {
                        let cell = OnceLock::new();
                        if let Some(cf) = lf.loaded.get() {
                            let _ = cell.set(cf.clone());
                        }
                        LazyParquetFile {
                            path: lf.path.clone(),
                            key: lf.key.clone(),
                            known_size: lf.known_size,
                            known_rows: lf.known_rows,
                            loaded: cell,
                        }
                    })
                    .collect(),
            ),
        }
    }
}

pub struct ParquetTableSource {
    name: String,
    paths: Vec<PathBuf>,
    keys: Vec<String>,
    physical_schema: Schema,
    schema: Schema,
    visible_schema: Option<Schema>,
    hive: HivePartitionSpec,
    partition_layout: PartitionLayoutSpec,
    pub(crate) physical_hive_values: Vec<HashMap<usize, goose_ir::ScalarValue>>,
    pub(crate) files: ParquetFiles,
    pub(crate) total_rows: Estimate<u64>,
    total_bytes: u64,
    column_estimates: Vec<ColumnEstimates>,
    pub(crate) object_store: Option<Arc<dyn ObjectStore>>,
    pub(crate) object_store_opts: ObjectStoreScanOptions,
    storage_credentials: crate::credentials::StorageCredentials,
    hive_partitioning: bool,
    revision: Option<crate::object_store::FileStamps>,
    pre_pruned_files: usize,
    /// First position of each file key in `files`, built on first lookup.
    file_slots: OnceLock<HashMap<String, usize>>,
}

pub(crate) fn is_parquet_ext(location: &str) -> bool {
    crate::glob_hive::is_parquet_extension(location)
}

pub(crate) struct ParquetListing {
    pub(crate) files: Vec<ExpandedFile>,
    pub(crate) sizes: HashMap<String, u64>,
    pub(crate) has_glob_or_dir: bool,
}

impl ParquetListing {
    pub(crate) fn expand(
        locations: &[String],
        credentials: &crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if locations.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file or URI",
            )));
        }
        let has_glob_or_dir = locations.iter().any(|l| {
            contains_glob(l)
                || (!crate::is_remote_uri(l)
                    && crate::local_path_from_location(l).is_ok_and(|p| p.is_dir()))
                || (crate::is_remote_uri(l) && !l.contains('?') && !is_parquet_ext(l))
        });

        let mut listed_sizes = HashMap::new();
        let expanded = expand_with_listed_sizes(
            locations,
            credentials,
            Some(is_parquet_ext),
            Some(&mut listed_sizes),
        )?;
        if expanded.is_empty() {
            return Err(exn::Exn::new(IoError::table_not_found(
                "ParquetTableSource found no matching Parquet files",
            )));
        }

        Ok(Self {
            files: expanded,
            sizes: listed_sizes,
            has_glob_or_dir,
        })
    }
}

impl ParquetTableSource {
    /// Opens an in-memory Parquet buffer without touching the local filesystem or disk cache.
    pub fn from_bytes(name: impl Into<String>, bytes: bytes::Bytes) -> exn::Result<Self, IoError> {
        let name = name.into();
        let key = format!("memory://{name}.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryBytesStore {
            key: key.clone(),
            data: bytes,
            local_replay: false,
        });
        Self::open_keys_with_object_store(name, vec![key], store, ObjectStoreScanOptions::default())
    }

    pub fn open(name: impl Into<String>, paths: Vec<PathBuf>) -> exn::Result<Self, IoError> {
        if paths.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        let keys: Vec<String> = paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let mut files = metadata::load_local_files_parallel(&keys, None)?;
        let total_rows: u64 = files.iter().map(|cf| cf.total_rows).sum();
        let total_bytes: u64 = files.iter().map(|cf| cf.file_size).sum();
        let revision = initial_revision(&files);
        let schema = unify_file_schemas(&mut files)?;
        let partition_layout = footer_partition_layout(&files, &[], None);

        Ok(Self {
            name: name.into(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: HivePartitionSpec::default(),
            partition_layout,
            physical_hive_values: Vec::new(),
            files: ParquetFiles::Eager(files),
            total_rows: Estimate::Exact {
                value: total_rows,
                source: Provenance::ParquetFooter,
            },
            total_bytes,
            object_store: None,
            object_store_opts: ObjectStoreScanOptions::default(),
            storage_credentials: Default::default(),
            hive_partitioning: true,
            revision,
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    /// Opens one or more local paths, globs (`*`, `?`, `**`), directories, or remote
    /// object-storage URIs (`s3://`, `gs://`, `az://`, `http(s)://`, `file://`), synthesizing
    /// virtual Hive partition columns (`key=value`) over the union of physical schemas.
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_hive(name, &locations, credentials, true)
    }

    /// Open the same listing and reader grants with optional partition discovery.
    pub fn open_locations_with_hive(
        name: impl Into<String>,
        locations: &[String],
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        let listing = ParquetListing::expand(locations, &credentials)?;
        Self::open_expanded_locations(
            name,
            &listing.files,
            &listing.sizes,
            credentials,
            listing.has_glob_or_dir,
            hive_partitioning,
        )
    }

    pub(crate) fn open_expanded_locations(
        name: impl Into<String>,
        expanded: &[ExpandedFile],
        listed_sizes: &HashMap<String, u64>,
        credentials: crate::credentials::StorageCredentials,
        has_glob_or_dir: bool,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        let any_remote = expanded.iter().any(|e| crate::is_remote_uri(&e.uri));
        if !any_remote && !has_glob_or_dir && !expanded.iter().any(|file| file.uri.contains('=')) {
            let paths = expanded
                .iter()
                .map(|e| crate::local_path_from_location(&e.uri))
                .collect::<exn::Result<Vec<_>, _>>()?;
            let mut source = Self::open(name, paths)?;
            source.hive_partitioning = hive_partitioning;
            source.storage_credentials = credentials;
            return Ok(source);
        }

        let store: Option<Arc<dyn ObjectStore>> = if any_remote {
            let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
                expanded[0].uri.clone(),
                credentials.clone(),
            )?);
            Some(crate::caching::wrap_with_process_cache(
                opendal as Arc<dyn ObjectStore>,
            ))
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        Self::open_expanded(
            name,
            expanded,
            listed_sizes,
            store,
            Default::default(),
            credentials,
            hive_partitioning,
        )
    }

    pub(crate) fn open_expanded(
        name: impl Into<String>,
        expanded: &[ExpandedFile],
        listed_sizes: &HashMap<String, u64>,
        store: Option<Arc<dyn ObjectStore>>,
        opts: ObjectStoreScanOptions,
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        if expanded.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        // Other partition files may extend the physical schema. For remote Hive discovery,
        // read only the trailer and footer so pruned files never supply data pages.
        let partition_files = if hive_partitioning { expanded } else { &[] };
        let footer_only = store.is_some()
            && !discover_hive_partitions(partition_files, &Schema::empty()).is_empty();
        let mut files = if let Some(store) = store.as_ref() {
            metadata::load_remote_files(
                store,
                expanded.iter().map(|file| file.uri.as_str()),
                listed_sizes,
                &opts,
                footer_only,
            )?
        } else {
            let local_keys: Vec<String> = expanded.iter().map(|file| file.uri.clone()).collect();
            metadata::load_local_files_parallel(&local_keys, None)?
        };
        let physical_schema = unify_file_schemas(&mut files)?;
        let discovered = discover_hive_partitions_full(partition_files, &physical_schema);
        if hive_partitioning {
            let virtual_names: std::collections::BTreeSet<String> = discovered
                .virtual_hive
                .fields
                .iter()
                .map(|f| f.name.to_ascii_lowercase())
                .collect();
            crate::dataset_layout::validate_hive_key_hierarchy(
                &discovered.per_file_key_order,
                &discovered.per_file_has_duplicate,
                &virtual_names,
            )?;
            validate_physical_hive_consistency(&files, &physical_schema, &discovered.raw_per_file)?;
        }
        let hive = discovered.virtual_hive;
        let file_schema_refs: Vec<&Schema> = files.iter().map(|f| &f.file_schema).collect();
        let encoding = detect_partition_encoding(&file_schema_refs, &discovered.all_path_keys);
        let partition_layout = footer_partition_layout(&files, &discovered.all_path_keys, encoding);
        let physical_hive_values: Vec<HashMap<usize, goose_ir::ScalarValue>> = files
            .iter()
            .enumerate()
            .map(|(file_idx, cf)| {
                let mut map = HashMap::new();
                if let Some(raw_map) = discovered.raw_per_file.get(file_idx) {
                    for (phys_idx, field) in physical_schema.fields().iter().enumerate() {
                        if cf.col_map[phys_idx].is_none()
                            && let Some(raw_opt) = raw_map.get(&field.name.to_ascii_lowercase())
                        {
                            map.insert(
                                phys_idx,
                                parse_hive_value_for_type(raw_opt.as_deref(), &field.data_type),
                            );
                        }
                    }
                }
                map
            })
            .collect();
        let mut schema = physical_schema.clone();
        schema.fields.extend(hive.fields.iter().cloned());
        let revision = initial_revision(&files);
        Ok(Self {
            name: name.into(),
            paths: files.iter().map(|f| f.path.clone()).collect(),
            keys: files.iter().map(|f| f.key.clone()).collect(),
            column_estimates: vec![ColumnEstimates::default(); physical_schema.len()],
            physical_schema,
            schema,
            visible_schema: None,
            hive,
            partition_layout,
            physical_hive_values,
            total_rows: Estimate::Exact {
                value: files.iter().map(|f| f.total_rows).sum(),
                source: Provenance::ParquetFooter,
            },
            total_bytes: files.iter().map(|f| f.file_size).sum(),
            files: ParquetFiles::Eager(files),
            object_store: store,
            object_store_opts: opts,
            storage_credentials: credentials,
            hive_partitioning,
            revision,
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    /// Opens a Parquet table backed by an async `ObjectStore` (e.g. `OpenDalObjectStore`,
    /// `CachingObjectStore`, or a test simulator) from local `PathBuf` keys.
    pub fn open_with_object_store(
        name: impl Into<String>,
        paths: Vec<PathBuf>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
    ) -> exn::Result<Self, IoError> {
        let keys = paths
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::open_keys_with_object_store(name, keys, store, opts)
    }

    /// Opens a Parquet table backed by an async `ObjectStore` over string object keys / URIs.
    /// Footers are loaded once via tail-read GET(s) through `store`, and query scans execute
    /// using either `NaiveSerial` or `AsyncPrefetchCoalesced` mode per `opts`.
    /// This synchronous API blocks on the I/O runtime, so call it on a blocking
    /// thread when integrating with an async runtime.
    pub fn open_keys_with_object_store(
        name: impl Into<String>,
        keys: Vec<String>,
        store: Arc<dyn ObjectStore>,
        opts: ObjectStoreScanOptions,
    ) -> exn::Result<Self, IoError> {
        if keys.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        let mut files = metadata::load_remote_files(
            &store,
            keys.iter().map(String::as_str),
            &HashMap::new(),
            &opts,
            false,
        )?;
        let paths = files.iter().map(|file| file.path.clone()).collect();
        let total_rows = files.iter().map(|file| file.total_rows).sum();
        let total_bytes = files.iter().map(|file| file.file_size).sum();
        let revision = initial_revision(&files);
        let schema = unify_file_schemas(&mut files)?;
        let partition_layout = footer_partition_layout(&files, &[], None);
        Ok(Self {
            name: name.into(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: HivePartitionSpec::default(),
            partition_layout,
            physical_hive_values: Vec::new(),
            files: ParquetFiles::Eager(files),
            total_rows: Estimate::Exact {
                value: total_rows,
                source: Provenance::ParquetFooter,
            },
            total_bytes,
            object_store: Some(store),
            object_store_opts: opts,
            storage_credentials: Default::default(),
            hive_partitioning: true,
            revision,
            pre_pruned_files: 0,
            file_slots: OnceLock::new(),
        }
        .with_virtual_filename())
    }

    fn with_virtual_filename(mut self) -> Self {
        let visible = self.schema.clone();
        if self.hive.add_filename(&mut self.schema, &self.keys) {
            self.visible_schema = Some(visible);
        }
        self
    }

    /// Makes the virtual filename visible to wildcard scans and schema inspection.
    pub fn with_filename(mut self) -> Self {
        self.visible_schema = None;
        self
    }

    /// Clones this `ParquetTableSource` (reusing cached metadata & `ObjectStore`) with new
    /// `ObjectStoreScanOptions` (e.g. switching between `NaiveSerial` and
    /// `AsyncPrefetchCoalesced`).
    pub fn with_object_store_options(&self, opts: ObjectStoreScanOptions) -> Self {
        Self {
            name: self.name.clone(),
            paths: self.paths.clone(),
            keys: self.keys.clone(),
            physical_schema: self.physical_schema.clone(),
            schema: self.schema.clone(),
            visible_schema: self.visible_schema.clone(),
            hive: self.hive.clone(),
            partition_layout: self.partition_layout.clone(),
            physical_hive_values: self.physical_hive_values.clone(),
            column_estimates: self.column_estimates.clone(),
            files: self.files.clone_files(),
            total_rows: self.total_rows,
            total_bytes: self.total_bytes,
            object_store: self.object_store.clone(),
            object_store_opts: opts,
            storage_credentials: self.storage_credentials.clone(),
            hive_partitioning: self.hive_partitioning,
            revision: self.revision.clone(),
            pre_pruned_files: self.pre_pruned_files,
            file_slots: OnceLock::new(),
        }
    }

    /// Returns a cloned `ParquetTableSource` whose [`PartitionLayoutSpec`] merges catalog-declared
    /// partition columns with any path-discovered Hive partition keys.
    pub fn with_declared_partition_columns(&self, declared: &[String]) -> Self {
        let mut cloned = self.with_object_store_options(self.object_store_opts.clone());
        let encoding = cloned.partition_layout.encoding.or_else(|| {
            if declared.is_empty() {
                None
            } else {
                let all_present = declared
                    .iter()
                    .all(|name| cloned.physical_schema.index_of(name).is_some());
                Some(if all_present {
                    crate::dataset_layout::PartitionColumnEncoding::InFileAndPath
                } else {
                    crate::dataset_layout::PartitionColumnEncoding::PathOnlyHive
                })
            }
        });
        cloned.partition_layout =
            PartitionLayoutSpec::merge(declared, &cloned.partition_layout.columns, encoding);
        cloned
    }

    pub fn physical_schema(&self) -> &Schema {
        &self.physical_schema
    }

    pub fn partition_layout(&self) -> &PartitionLayoutSpec {
        &self.partition_layout
    }

    pub fn partition_columns(&self) -> Vec<String> {
        // The implicit filename column is hidden and is never a sink partition key.
        let visible = self.schema();
        if !self.partition_layout.is_empty() {
            return self
                .partition_layout
                .columns
                .iter()
                .filter_map(|name| {
                    visible
                        .index_of(name)
                        .map(|idx| visible.field(idx).name.clone())
                })
                .collect();
        }
        self.hive
            .fields
            .iter()
            .filter(|field| visible.index_of(&field.name).is_some())
            .map(|field| field.name.clone())
            .collect()
    }

    fn estimated_totals(&self) -> Option<(Estimate<u64>, u64)> {
        if self.total_bytes != 0 {
            return Some((self.total_rows, self.total_bytes));
        }
        match &self.files {
            ParquetFiles::Eager(_) => Some((self.total_rows, self.total_bytes)),
            ParquetFiles::Lazy(lazy) => lazy
                .iter()
                .try_fold((0u64, 0u64), |(rows, bytes), file| {
                    let loaded = file.loaded.get()?;
                    Some((
                        rows.saturating_add(loaded.total_rows),
                        bytes.saturating_add(loaded.file_size),
                    ))
                })
                .map(|(rows, bytes)| {
                    (
                        Estimate::Exact {
                            value: rows,
                            source: Provenance::ParquetFooter,
                        },
                        bytes,
                    )
                }),
        }
    }

    fn prefetch_lazy_files(&self, indices: &[usize]) -> exn::Result<(), IoError> {
        self.prefetch_lazy_files_with(indices, &uninterrupted)
    }

    /// Loads deferred footers, polling `interrupt` for every file and while decoding it.
    pub(super) fn prefetch_lazy_files_with(
        &self,
        indices: &[usize],
        interrupt: Interrupt<'_>,
    ) -> exn::Result<(), IoError> {
        let ParquetFiles::Lazy(lazy_files) = &self.files else {
            return Ok(());
        };
        let uncached: Vec<usize> = indices
            .iter()
            .copied()
            .filter(|&idx| lazy_files[idx].loaded.get().is_none())
            .collect();
        if uncached.len() <= 1 {
            return Ok(());
        }
        let loaded = if let Some(store) = self.object_store.as_ref() {
            let entries: Vec<(&str, Option<u64>)> = uncached
                .iter()
                .map(|&idx| {
                    let lf = &lazy_files[idx];
                    (lf.key.as_str(), lf.known_size)
                })
                .collect();
            metadata::load_remote_files_with_known_sizes(
                store,
                entries,
                &self.object_store_opts,
                false,
                Some(&self.physical_schema),
                interrupt,
            )?
        } else {
            let keys: Vec<String> = uncached
                .iter()
                .map(|&idx| lazy_files[idx].key.clone())
                .collect();
            metadata::load_local_files_parallel_with(&keys, Some(&self.physical_schema), interrupt)?
        };
        for (idx, cf) in uncached.into_iter().zip(loaded) {
            let _ = lazy_files[idx].loaded.set(cf);
        }
        Ok(())
    }

    fn ensure_lazy_file(&self, idx: usize) -> exn::Result<&CachedParquetFile, IoError> {
        self.ensure_lazy_file_with(idx, &uninterrupted)
    }

    pub(super) fn ensure_lazy_file_with(
        &self,
        idx: usize,
        interrupt: Interrupt<'_>,
    ) -> exn::Result<&CachedParquetFile, IoError> {
        let ParquetFiles::Lazy(lazy_files) = &self.files else {
            return Ok(&self.files.eager_slice()[idx]);
        };
        let lf = &lazy_files[idx];
        if let Some(cf) = lf.loaded.get() {
            return Ok(cf);
        }
        let cf = metadata::load_single_parquet_file_with(
            &lf.key,
            self.object_store.as_ref(),
            lf.known_size,
            Some(&self.physical_schema),
            false,
            interrupt,
        )?;
        let _ = lf.loaded.set(cf);
        Ok(lf.loaded.get().expect("lazy file initialized"))
    }

    pub(crate) fn from_stage_scan(
        name: &str,
        scan: ParquetStageScan,
        footer_blobs: &[bytes::Bytes],
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<Self>, IoError> {
        let physical_schema = scan.physical_schema.into_ir()?;
        let mut hive_fields = Vec::with_capacity(scan.hive_fields.len());
        for f in scan.hive_fields {
            hive_fields.push(f.into_ir()?);
        }
        let mut full_fields = physical_schema.fields.to_vec();
        full_fields.extend(hive_fields.iter().cloned());
        let schema = Schema::new(full_fields);
        let visible_schema = crate::stage_scan::without_hidden_virtual(
            &schema,
            hive_fields.len(),
            scan.hidden_virtual_cols,
        )?;

        let first_remote = scan
            .files
            .iter()
            .find(|f| crate::is_remote_uri(&f.key))
            .map(|f| f.key.as_str());
        let object_store: Option<Arc<dyn ObjectStore>> = if let Some(remote) = first_remote {
            Some(crate::open_store_for_location(remote, credentials.clone())?)
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        let mut paths = Vec::with_capacity(scan.files.len());
        let mut keys = Vec::with_capacity(scan.files.len());
        let mut per_file_values = Vec::with_capacity(scan.files.len());
        let mut lazy_files = Vec::with_capacity(scan.files.len());
        let mut total_rows = 0u64;
        let mut row_source = Provenance::ParquetFooter;
        let mut total_bytes = 0u64;

        let local_snapshot = object_store.is_none()
            && hive_fields.len() == scan.hidden_virtual_cols
            && scan.pre_pruned_files == 0
            && (1..=local_snapshot::MAX_FILES).contains(&scan.files.len())
            && scan
                .files
                .iter()
                .all(|file| file.file_rows.is_some() && !file.key.contains('='));

        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let path = PathBuf::from(&f.key);
            let cell = OnceLock::new();
            let mut decoded_from_blob = false;
            if object_store.is_some()
                && let (Some(sz), Some(bidx)) = (f.file_size, f.footer_blob_idx)
                && let Some(blob) = footer_blobs.get(bidx)
                && (blob.len() as u64) <= sz
            {
                let footer_start = sz - blob.len() as u64;
                let slice = ColumnChunkSlice::from_bytes(blob.clone(), footer_start, sz);
                let reader = SerializedFileReader::new(slice).map_err(|e| {
                    IoError::data_corruption(format!(
                        "Failed to decode stage Parquet footer for '{}': {e}",
                        f.key
                    ))
                })?;
                let meta = Arc::new(reader.metadata().clone());
                let cf = build_cached_parquet_file(
                    self::metadata::ParquetFileInput {
                        path: path.clone(),
                        key: f.key.clone(),
                        pread: None,
                        metadata: meta,
                        footer_and_tail: Some((blob.clone(), blob.clone())),
                        file_size: sz,
                    },
                    Some(&physical_schema),
                )?;
                total_rows += cf.total_rows;
                total_bytes += sz;
                decoded_from_blob = true;
                let _ = cell.set(cf);
            }
            if !decoded_from_blob {
                if f.file_rows.is_none() {
                    row_source = Provenance::StageFallback;
                } else if row_source == Provenance::ParquetFooter {
                    row_source = Provenance::StageMetadata;
                }
                total_rows =
                    total_rows.saturating_add(f.file_rows.unwrap_or(scan.fallback_rows_per_file));
                total_bytes =
                    total_bytes.saturating_add(f.file_size.unwrap_or(scan.fallback_bytes_per_file));
            }
            paths.push(path.clone());
            keys.push(f.key.clone());
            lazy_files.push(LazyParquetFile {
                path,
                key: f.key,
                known_size: f.file_size,
                known_rows: f.file_rows,
                loaded: cell,
            });
        }

        let hive = HivePartitionSpec {
            fields: hive_fields,
            per_file_values,
        };
        // Reuse the worker's version-checked open descriptors for an ordinary
        // local stage. The wire schema and virtual values still bind the scan.
        // Leave unavailable or incompatible inputs to the usual lazy reader.
        if local_snapshot {
            let listing = ParquetListing {
                files: keys
                    .iter()
                    .map(|uri| ExpandedFile {
                        uri: uri.clone(),
                        scan_root: None,
                    })
                    .collect(),
                sizes: HashMap::new(),
                has_glob_or_dir: false,
            };
            if let Ok(Some(source)) =
                listing
                    .open_shared(name, credentials.clone(), false)
                    .map(|s| {
                        Some(s).filter(|source| {
                            source.physical_schema == physical_schema
                                && source.schema == schema
                                && source.visible_schema == visible_schema
                                && source.keys == keys
                                && source.hive.per_file_values == hive.per_file_values
                        })
                    })
            {
                return Ok(source);
            }
        }
        let all_eager = hive.fields.len() == scan.hidden_virtual_cols
            && !lazy_files.is_empty()
            && lazy_files.iter().all(|lf| lf.loaded.get().is_some());
        let files = if all_eager {
            ParquetFiles::Eager(
                lazy_files
                    .into_iter()
                    .map(|lf| lf.loaded.into_inner().expect("verified loaded"))
                    .collect(),
            )
        } else {
            ParquetFiles::Lazy(lazy_files)
        };
        Ok(Arc::new(Self {
            name: name.to_owned(),
            paths,
            keys,
            column_estimates: vec![ColumnEstimates::default(); schema.len()],
            physical_schema,
            schema,
            visible_schema,
            hive,
            partition_layout: PartitionLayoutSpec::default(),
            physical_hive_values: Vec::new(),
            files,
            total_rows: match row_source {
                Provenance::ParquetFooter => Estimate::Exact {
                    value: total_rows,
                    source: row_source,
                },
                _ => Estimate::Point {
                    value: total_rows,
                    source: row_source,
                },
            },
            total_bytes,
            object_store,
            object_store_opts: ObjectStoreScanOptions::default(),
            storage_credentials: credentials,
            hive_partitioning: true,
            revision: None,
            pre_pruned_files: scan.pre_pruned_files,
            file_slots: OnceLock::new(),
        }))
    }

    /// Loads and returns metadata for all files in this source (used by maintenance diagnostics).
    pub fn load_all_files(&self) -> exn::Result<Vec<CachedParquetFile>, IoError> {
        match &self.files {
            ParquetFiles::Eager(files) => Ok(files.clone()),
            ParquetFiles::Lazy(lazy) => {
                let all_indices: Vec<usize> = (0..lazy.len()).collect();
                self.prefetch_lazy_files(&all_indices)?;
                let mut out = Vec::with_capacity(lazy.len());
                for idx in 0..lazy.len() {
                    out.push(self.ensure_lazy_file(idx)?.clone());
                }
                Ok(out)
            }
        }
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    pub fn object_store(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.object_store.as_ref()
    }

    pub fn paths(&self) -> &[PathBuf] {
        &self.paths
    }

    pub fn files(&self) -> &[CachedParquetFile] {
        self.files.eager_slice()
    }

    /// Returns the loaded footer for `key` without scanning every file on each tail split.
    fn loaded_file(&self, key: &str) -> Option<&CachedParquetFile> {
        let slots = self.file_slots.get_or_init(|| {
            let mut slots = HashMap::with_capacity(self.files.len());
            match &self.files {
                ParquetFiles::Eager(files) => {
                    for (slot, file) in files.iter().enumerate() {
                        slots.entry(file.key.clone()).or_insert(slot);
                    }
                }
                ParquetFiles::Lazy(files) => {
                    for (slot, file) in files.iter().enumerate() {
                        slots.entry(file.key.clone()).or_insert(slot);
                    }
                }
            }
            slots
        });
        let slot = *slots.get(key)?;
        match &self.files {
            ParquetFiles::Eager(files) => files.get(slot),
            // A repeated lazy key may have loaded only a later entry.
            ParquetFiles::Lazy(files) => files[slot].loaded.get().or_else(|| {
                files[slot + 1..]
                    .iter()
                    .filter(|f| f.key == key)
                    .find_map(|f| f.loaded.get())
            }),
        }
    }

    pub(crate) fn partition_tests(
        &self,
        filters: &[Expr],
        runtime: &[RuntimeFilter],
    ) -> Vec<(usize, filter::ColumnPredicate)> {
        if self.hive.is_empty() {
            return Vec::new();
        }
        let physical = self.physical_schema.len();
        let mut tests = filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
            .filter_map(|e| filter::column_predicate(&self.schema, &e))
            .filter_map(|(idx, pred)| Some((idx.checked_sub(physical)?, pred)))
            .collect::<Vec<_>>();
        for rf in runtime {
            if let Some(idx) = self.schema.index_of(&rf.column_name)
                && idx >= physical
                && rf
                    .logical_type()
                    .is_none_or(|tag| *tag == self.schema.field(idx).data_type)
            {
                tests.push((
                    idx - physical,
                    filter::ColumnPredicate::Early(
                        crate::parquet_decoder::EarlyPredicate::Runtime(rf.clone()),
                    ),
                ));
            }
        }
        tests
    }

    pub(super) fn partition_rejected(
        &self,
        file: usize,
        tests: &[(usize, filter::ColumnPredicate)],
    ) -> exn::Result<bool, IoError> {
        for (index, test) in tests {
            let value = self
                .hive
                .per_file_values
                .get(file)
                .and_then(|row| row.get(*index))
                .ok_or_else(|| IoError::data_corruption("Missing Parquet partition value"))?;
            if test
                .select(&Vector::new_constant(value.clone(), 1), None)?
                .is_empty_selection()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn plan_filtered_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut tests = Vec::new();
        let mut expanded = None;
        for expr in filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
        {
            if let Some((idx, pred)) = filter::column_predicate(&self.physical_schema, &expr)
                && !pred.is_early()
            {
                let cols = expanded.get_or_insert_with(|| {
                    projection.map_or_else(|| (0..self.schema().len()).collect(), <[usize]>::to_vec)
                });
                let pos = cols.iter().position(|c| *c == idx).unwrap_or_else(|| {
                    cols.push(idx);
                    cols.len() - 1
                });
                tests.push((pos, pred));
            }
        }
        let (mut morsels, stats) = self.plan_files(
            expanded.as_deref().or(projection),
            filters,
            runtime,
            morsel_size,
            drivers,
            owned,
        )?;
        if !tests.is_empty() {
            let output = match projection {
                Some(cols) => self.schema.project(cols).map_err(IoError::from)?,
                None => self.schema().clone(),
            };
            let filters = Arc::new(BatchFilters {
                output: Arc::new(output),
                tests,
            });
            morsels = morsels
                .into_iter()
                .map(|inner| {
                    let mut pm = inner
                        .downcast_custom::<ParquetMorsel>()
                        .expect("plan_files yields ParquetMorsel")
                        .clone();
                    pm.plan
                        .get_or_insert_with(|| Box::new(ParquetMorselPlan::default()))
                        .filters = Some(Arc::clone(&filters));
                    IoMorsel::custom(pm)
                })
                .collect();
        }
        Ok((morsels, stats))
    }
}

fn footer_partition_layout(
    files: &[CachedParquetFile],
    path_keys: &[String],
    encoding: Option<crate::dataset_layout::PartitionColumnEncoding>,
) -> PartitionLayoutSpec {
    let footer_partitions = files
        .iter()
        .map(|f| crate::dataset_layout::decode_footer_partition_columns(&f.metadata))
        .find(|columns| !columns.is_empty())
        .unwrap_or_default();
    PartitionLayoutSpec::merge(&footer_partitions, path_keys, encoding)
}

fn validate_physical_hive_consistency(
    files: &[CachedParquetFile],
    physical_schema: &Schema,
    raw_per_file: &[HashMap<String, Option<String>>],
) -> exn::Result<(), IoError> {
    for (file_idx, cf) in files.iter().enumerate() {
        let Some(raw_map) = raw_per_file.get(file_idx) else {
            continue;
        };
        if raw_map.is_empty() {
            continue;
        }
        for (phys_idx, field) in physical_schema.fields().iter().enumerate() {
            let Some(raw_opt) = raw_map.get(&field.name.to_ascii_lowercase()) else {
                continue;
            };
            let expected = parse_hive_value_for_type(raw_opt.as_deref(), &field.data_type);
            if raw_opt.is_some() && expected.is_null() {
                exn::bail!(IoError::data_corruption(format!(
                    "Partition value conflict in '{}': path value {:?} is incompatible with column '{}' type {}",
                    crate::redact_uri(&cf.key),
                    raw_opt,
                    field.name,
                    field.data_type.sql_name()
                )));
            }
            let Some(file_col) = cf.col_map[phys_idx] else {
                continue;
            };
            if cf.total_rows == 0 {
                continue;
            }
            for rg_idx in 0..cf.metadata.num_row_groups() {
                let rg_rows = row_group_rows(cf.metadata.row_group(rg_idx))? as u64;
                if rg_rows == 0 {
                    continue;
                }
                if let Some(stats) = cf.rg_col_stats(rg_idx, phys_idx) {
                    if expected.is_null() {
                        if stats.min.is_some()
                            || stats.max.is_some()
                            || stats.null_count.is_some_and(|n| n < rg_rows)
                        {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects NULL for '{}' but file contains non-null values",
                                crate::redact_uri(&cf.key),
                                field.name
                            )));
                        }
                        if stats.null_count == Some(rg_rows) {
                            continue;
                        }
                    } else {
                        if stats.null_count.is_some_and(|n| n > 0)
                            || stats.min.as_ref().is_some_and(|m| m != &expected)
                            || stats.max.as_ref().is_some_and(|m| m != &expected)
                        {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects '{}' = {} but file contains conflicting values",
                                crate::redact_uri(&cf.key),
                                field.name,
                                expected
                            )));
                        }
                        if stats.null_count == Some(0)
                            && stats.min.as_ref() == Some(&expected)
                            && stats.max.as_ref() == Some(&expected)
                        {
                            continue;
                        }
                    }
                }
                // Fallback when row-group min/max/null_count stats are absent or incomplete:
                // decode the partition column for this local row group to enforce fail-closed
                // consistency even when the query projects away the partition column.
                if let Some(pread) = &cf.pread
                    && cf.root_leaf_ranges[file_col].len() == 1
                {
                    let leaf_col = cf.root_leaf_ranges[file_col].start;
                    let reader = SerializedFileReader::new(pread.clone()).map_err(|e| {
                        IoError::data_corruption(format!("Failed to read Parquet file: {e}"))
                    })?;
                    let rg_reader = reader.get_row_group(rg_idx).map_err(|e| {
                        IoError::data_corruption(format!("Failed to read Parquet row group: {e}"))
                    })?;
                    let batch = morsel::decode_rg_column_slice(
                        rg_reader.as_ref(),
                        leaf_col,
                        &cf.file_schema.field(file_col).data_type,
                        0,
                        rg_rows as usize,
                    )?;
                    let col = if batch.data_type() != field.data_type {
                        goose_function::cast_vector(&batch, &field.data_type)
                            .map_err(IoError::from_vector)?
                    } else {
                        batch
                    };
                    for row in 0..col.len() {
                        let actual = col.get_scalar(row);
                        if actual != expected {
                            exn::bail!(IoError::data_corruption(format!(
                                "Partition value conflict in '{}': path expects '{}' = {} but row {row} has {}",
                                crate::redact_uri(&cf.key),
                                field.name,
                                expected,
                                actual
                            )));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
pub(crate) fn synthetic_parquet_table_source(cached: CachedParquetFile) -> ParquetTableSource {
    let schema = cached.file_schema.clone();
    let total = cached.total_rows;
    ParquetTableSource {
        name: "synthetic".to_string(),
        paths: vec![],
        keys: vec!["synthetic.parquet".to_string()],
        column_estimates: vec![ColumnEstimates::default(); schema.len()],
        physical_schema: schema.clone(),
        schema,
        visible_schema: None,
        hive: HivePartitionSpec::default(),
        partition_layout: PartitionLayoutSpec::default(),
        physical_hive_values: Vec::new(),
        files: ParquetFiles::Eager(vec![cached]),
        total_rows: Estimate::Exact {
            value: total,
            source: Provenance::ParquetFooter,
        },
        total_bytes: 0,
        object_store: None,
        object_store_opts: Default::default(),
        storage_credentials: Default::default(),
        hive_partitioning: true,
        revision: None,
        pre_pruned_files: 0,
        file_slots: Default::default(),
    }
}
