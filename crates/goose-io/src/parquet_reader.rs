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
mod cached_file;
pub(crate) mod cursor;
mod local_snapshot;
pub(crate) mod metadata;
pub(crate) mod morsel;
pub(crate) mod page_index;
pub(crate) mod planning;
pub(crate) mod prefetch;
mod stage;
mod stats;
mod table_source;

use std::collections::HashMap;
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
pub(crate) use alignment::open_parquet_morsel_cursor;
#[cfg(feature = "test-utils")]
pub(crate) use alignment::open_scan_cursor;
pub(crate) use alignment::open_scan_cursor_in;
pub(crate) use alignment::parallel_row_group_threshold;
pub(crate) use alignment::plan_parquet_prefetch;
pub(crate) use alignment::prefetch_parquet_morsel;
pub(crate) use alignment::read_parquet_morsel_streaming;
use alignment::requested_columns;
pub(crate) use alignment::row_group_stride;
pub(crate) use alignment::stream_parquet_or_hive;
pub(crate) use alignment::stream_parquet_or_hive_in;
use alignment::tail_morsel;
use alignment::unify_file_schemas;
pub use cached_file::CachedParquetFile;
use cached_file::Interrupt;
pub use cached_file::LazyParquetFile;
use cached_file::MAX_STAGE_INLINE_FOOTER_BYTES;
pub(crate) use cached_file::ParquetFiles;
pub(crate) use cached_file::ParquetListing;
use cached_file::initial_revision;
pub(crate) use cached_file::is_parquet_ext;
pub(crate) use cached_file::row_group_span;
pub(crate) use cached_file::uninterrupted;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_parquet::filter;
pub(crate) use goose_parquet::schema::is_direct_fixed_storage;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use stage::footer_partition_layout;
#[cfg(feature = "test-utils")]
pub(crate) use stage::synthetic_parquet_table_source;
use stage::validate_physical_hive_consistency;
pub use stats::ColumnEstimates;

pub(crate) use self::filter::collect_table_early_predicates;
pub(crate) use self::filter::parquet_supports_exact_filter;
pub(crate) use self::filter::parquet_supports_exact_runtime_filter;
pub(crate) use self::local_snapshot::Snapshots;
pub(crate) use self::metadata::extract_rg_col_stats_with_order;
pub(crate) use self::metadata::map_parquet_type;
pub use self::metadata::read_parquet_schema;
pub(crate) use self::metadata::rg_compressed_bytes;
pub(crate) use self::metadata::row_group_rows;
pub(crate) use self::morsel::decode_rg_column_slice;
pub(crate) use self::morsel::stream_planned_parquet_morsel;
use self::prefetch::ObjectStoreScanOptions;
use crate::IoError;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::detect_partition_encoding;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::discover_hive_partitions;
use crate::glob_hive::discover_hive_partitions_full;
use crate::glob_hive::parse_hive_value_for_type;
use crate::object_store::ObjectStore;
use crate::object_store::memory::MemoryBytesStore;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

pub(crate) fn ambient_host() -> Arc<goose_ir::GlobalContext> {
    crate::caching::ambient_host()
}

pub(crate) fn ambient_io() -> Arc<crate::IoGlobalContext> {
    crate::IoGlobalContext::of(&ambient_host())
}

pub struct ParquetTableSource {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) name: String,
    pub(crate) paths: Vec<PathBuf>,
    pub(crate) keys: Vec<String>,
    pub(crate) physical_schema: Schema,
    pub(crate) schema: Schema,
    pub(crate) visible_schema: Option<Schema>,
    pub(crate) hive: HivePartitionSpec,
    pub(crate) partition_layout: PartitionLayoutSpec,
    pub(crate) physical_hive_values: Vec<HashMap<usize, goose_ir::ScalarValue>>,
    pub(crate) files: ParquetFiles,
    pub(crate) total_rows: Estimate<u64>,
    pub(crate) total_bytes: u64,
    pub(crate) column_estimates: Vec<ColumnEstimates>,
    pub(crate) object_store: Option<Arc<dyn ObjectStore>>,
    pub(crate) object_store_opts: ObjectStoreScanOptions,
    pub(crate) storage_credentials: crate::credentials::StorageCredentials,
    pub(crate) hive_partitioning: bool,
    pub(crate) revision: Option<crate::object_store::FileStamps>,
    pub(crate) pre_pruned_files: usize,
    /// First position of each file key in `files`, built on first lookup.
    pub(crate) file_slots: OnceLock<HashMap<String, usize>>,
}

impl ParquetTableSource {
    /// Opens an in-memory Parquet buffer without touching the local filesystem or disk cache.
    pub fn from_bytes(name: impl Into<String>, bytes: bytes::Bytes) -> exn::Result<Self, IoError> {
        Self::from_bytes_for_host(ambient_host(), name, bytes)
    }

    pub fn from_bytes_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: impl Into<String>,
        bytes: bytes::Bytes,
    ) -> exn::Result<Self, IoError> {
        let name = name.into();
        let key = format!("memory://{name}.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryBytesStore {
            key: key.clone(),
            data: bytes,
            local_replay: false,
        });
        let opts = ObjectStoreScanOptions::default_for_host(&host);
        Self::open_keys_with_object_store_for_host(host, name, vec![key], store, opts)
    }

    pub fn open(name: impl Into<String>, paths: Vec<PathBuf>) -> exn::Result<Self, IoError> {
        Self::open_for_host(ambient_host(), name, paths)
    }

    pub fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: impl Into<String>,
        paths: Vec<PathBuf>,
    ) -> exn::Result<Self, IoError> {
        if paths.is_empty() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "ParquetTableSource requires at least one file",
            )));
        }
        let io = crate::IoGlobalContext::of(&host);
        let keys: Vec<String> = paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let mut files = metadata::load_local_files_parallel_for_host(&host, &io, &keys, None)?;
        let total_rows: u64 = files.iter().map(|cf| cf.total_rows).sum();
        let total_bytes: u64 = files.iter().map(|cf| cf.file_size).sum();
        let revision = initial_revision(&files);
        let schema = unify_file_schemas(&mut files)?;
        let partition_layout = footer_partition_layout(&files, &[], None);
        let object_store_opts = ObjectStoreScanOptions::default_for_host(&host);

        Ok(Self {
            host,
            io,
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
            object_store_opts,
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

    pub fn open_locations_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_hive_for_host(host, name, &locations, credentials, true)
    }

    /// Open the same listing and reader grants with optional partition discovery.
    pub fn open_locations_with_hive(
        name: impl Into<String>,
        locations: &[String],
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_hive_for_host(
            ambient_host(),
            name,
            locations,
            credentials,
            hive_partitioning,
        )
    }

    pub fn open_locations_with_hive_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: impl Into<String>,
        locations: &[String],
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        let listing = ParquetListing::expand(locations, &credentials)?;
        Self::open_expanded_locations_for_host(
            host,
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
        Self::open_expanded_locations_for_host(
            ambient_host(),
            name,
            expanded,
            listed_sizes,
            credentials,
            has_glob_or_dir,
            hive_partitioning,
        )
    }

    pub(crate) fn open_expanded_locations_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
            let mut source = Self::open_for_host(host, name, paths)?;
            source.hive_partitioning = hive_partitioning;
            source.storage_credentials = credentials;
            return Ok(source);
        }

        let io = crate::IoGlobalContext::of(&host);
        let store: Option<Arc<dyn ObjectStore>> = if any_remote {
            let opendal = Arc::new(crate::OpenDalObjectStore::from_uri_with_host_and_io(
                Arc::clone(&host),
                Arc::clone(&io),
                expanded[0].uri.clone(),
                credentials.clone(),
            )?);
            Some(crate::caching::wrap_with_process_cache_in(
                &io,
                opendal as Arc<dyn ObjectStore>,
            ))
        } else {
            // Local filesystem paths read directly via OS page cache / pread;
            // never duplicate local NVMe bytes into the remote object disk cache.
            None
        };

        let opts = ObjectStoreScanOptions::default_for_host(&host);
        Self::open_expanded_for_host(
            host,
            name,
            expanded,
            listed_sizes,
            store,
            opts,
            credentials,
            hive_partitioning,
        )
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn open_expanded(
        name: impl Into<String>,
        expanded: &[ExpandedFile],
        listed_sizes: &HashMap<String, u64>,
        store: Option<Arc<dyn ObjectStore>>,
        opts: ObjectStoreScanOptions,
        credentials: crate::credentials::StorageCredentials,
        hive_partitioning: bool,
    ) -> exn::Result<Self, IoError> {
        Self::open_expanded_for_host(
            ambient_host(),
            name,
            expanded,
            listed_sizes,
            store,
            opts,
            credentials,
            hive_partitioning,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal constructor forwards pre-expanded locations, sizes, store, options, and credentials"
    )]
    pub(crate) fn open_expanded_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
        let io = crate::IoGlobalContext::of(&host);
        // Other partition files may extend the physical schema. For remote Hive discovery,
        // read only the trailer and footer so pruned files never supply data pages.
        let partition_files = if hive_partitioning { expanded } else { &[] };
        let footer_only = store.is_some()
            && !discover_hive_partitions(partition_files, &Schema::empty()).is_empty();
        let mut files = if let Some(store) = store.as_ref() {
            metadata::load_remote_files_for_host(
                &host,
                &io,
                store,
                expanded.iter().map(|file| file.uri.as_str()),
                listed_sizes,
                &opts,
                footer_only,
            )?
        } else {
            let local_keys: Vec<String> = expanded.iter().map(|file| file.uri.clone()).collect();
            metadata::load_local_files_parallel_for_host(&host, &io, &local_keys, None)?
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
            host,
            io,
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
        Self::open_keys_with_object_store_for_host(ambient_host(), name, keys, store, opts)
    }

    pub fn open_keys_with_object_store_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
        let io = crate::IoGlobalContext::of(&host);
        let mut files = metadata::load_remote_files_for_host(
            &host,
            &io,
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
            host,
            io,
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
            host: Arc::clone(&self.host),
            io: Arc::clone(&self.io),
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

    pub(crate) fn estimated_totals(&self) -> Option<(Estimate<u64>, u64)> {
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

    pub(crate) fn prefetch_lazy_files(&self, indices: &[usize]) -> exn::Result<(), IoError> {
        self.prefetch_lazy_files_with_opts(indices, &self.object_store_opts, &uninterrupted)
    }

    /// Loads deferred footers, polling `interrupt` for every file and while decoding it.
    pub(crate) fn prefetch_lazy_files_with(
        &self,
        indices: &[usize],
        interrupt: Interrupt<'_>,
    ) -> exn::Result<(), IoError> {
        self.prefetch_lazy_files_with_opts(indices, &self.object_store_opts, interrupt)
    }

    pub(crate) fn prefetch_lazy_files_with_opts(
        &self,
        indices: &[usize],
        scan_opts: &ObjectStoreScanOptions,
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
            metadata::load_remote_files_with_known_sizes_for_host(
                &self.host,
                &self.io,
                store,
                entries,
                scan_opts,
                false,
                Some(&self.physical_schema),
                interrupt,
            )?
        } else {
            let keys: Vec<String> = uncached
                .iter()
                .map(|&idx| lazy_files[idx].key.clone())
                .collect();
            metadata::load_local_files_parallel_with_for_host(
                &self.host,
                &self.io,
                &keys,
                Some(&self.physical_schema),
                interrupt,
            )?
        };
        for (idx, cf) in uncached.into_iter().zip(loaded) {
            let _ = lazy_files[idx].loaded.set(cf);
        }
        Ok(())
    }

    pub(crate) fn ensure_lazy_file(&self, idx: usize) -> exn::Result<&CachedParquetFile, IoError> {
        self.ensure_lazy_file_with(idx, &uninterrupted)
    }

    pub(crate) fn ensure_lazy_file_with(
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
        let cf = metadata::load_single_parquet_file_with_in(
            &self.io,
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
    pub(crate) fn loaded_file(&self, key: &str) -> Option<&CachedParquetFile> {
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

    pub(crate) fn partition_rejected(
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

    pub(crate) fn plan_filtered_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut tests = Vec::new();
        let mut expanded = None;
        for expr in req
            .filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
        {
            if let Some((idx, pred)) = filter::column_predicate(&self.physical_schema, &expr)
                && !pred.is_early()
            {
                let cols = expanded.get_or_insert_with(|| {
                    req.projection
                        .map_or_else(|| (0..self.schema().len()).collect(), <[usize]>::to_vec)
                });
                let pos = cols.iter().position(|c| *c == idx).unwrap_or_else(|| {
                    cols.push(idx);
                    cols.len() - 1
                });
                tests.push((pos, pred));
            }
        }
        let plan_req = goose_vector::ScanPlanRequest {
            projection: expanded.as_deref().or(req.projection),
            ..req
        };
        let (mut morsels, stats) = self.plan_files(plan_req, owned)?;
        if !tests.is_empty() {
            let output = match req.projection {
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
