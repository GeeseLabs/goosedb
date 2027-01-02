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

//! Local, remote, and snapshot-reopening constructors for
//! [`crate::iceberg::reader::IcebergTableSource`].

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use goose_ir::DataType;
use parking_lot::RwLock;

use crate::IoError;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::metadata;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::local_iceberg_path;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::reader::GooseFileCache;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::LazyDeleteCache;
use crate::iceberg::reader::ParquetFooterCache;
use crate::iceberg::reader::ResolvedDirs;
use crate::iceberg::reader::statistics;
use crate::object_store::ObjectStore;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::table_source::ScanPlanStats;

pub(crate) struct LoadedLocationMetadata {
    pub(crate) metadata_location: String,
    pub(crate) table_dir: PathBuf,
    pub(crate) metadata: IcebergTableMetadata,
    pub(crate) store: Option<Arc<dyn ObjectStore>>,
}

/// Discovers and loads only the current Iceberg `*.metadata.json` for `location` (local path or
/// remote URI), enforcing `LocationPolicy` and remote-location confinement without reading any
/// manifest list or manifest `.avro` files.
pub(crate) fn load_table_metadata_at_location(
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<LoadedLocationMetadata, IoError> {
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
        let store: Arc<dyn ObjectStore> = crate::caching::wrap_with_process_cache(opendal.clone());
        let (metadata_location, metadata) = if location.trim_end_matches('/').ends_with(".json") {
            let metadata = IcebergTableMetadata::load_from_store(&store, location)?;
            (location.to_owned(), metadata)
        } else {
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
            (meta_uri, metadata)
        };
        if !crate::is_remote_uri(&metadata.location) && !metadata.snapshots.is_empty() {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg table metadata cannot point to a local location"
            ));
        }
        return Ok(LoadedLocationMetadata {
            metadata_location,
            table_dir: PathBuf::new(),
            metadata,
            store: Some(store),
        });
    }
    let local_path = crate::absolute_local_path(location)?;
    policy.check_concrete_read_path(&local_path.to_string_lossy())?;
    if policy.local == crate::LocalPathPolicy::Unrestricted
        && policy.denied_local_roots().is_empty()
    {
        let metadata_path = if local_path.is_file() {
            local_path.clone()
        } else {
            metadata::find_latest_metadata_file_with_version(&local_path.join("metadata"))?.1
        };
        policy.check_concrete_read_path(&metadata_path.to_string_lossy())?;
        let metadata = IcebergTableMetadata::load_from_file(&metadata_path)?;
        let table_dir = if local_path.is_file() {
            derive_local_table_dir(&metadata_path, &metadata.location)
        } else {
            local_path
        };
        return Ok(LoadedLocationMetadata {
            metadata_location: metadata_path.to_string_lossy().into_owned(),
            table_dir,
            metadata,
            store: None,
        });
    }
    let metadata_path = if local_path.is_file() {
        local_path
    } else {
        crate::iceberg::metadata::discover_local_metadata_checked(
            &local_path.join("metadata"),
            policy,
        )?
        .map(|(_, path)| path)
        .ok_or_else(|| IoError::table_not_found("No Iceberg metadata at the requested location"))?
    };
    let metadata_location = metadata_path.to_string_lossy().into_owned();
    let store: Arc<dyn ObjectStore> = Arc::new(crate::OpenDalObjectStore::with_credentials(
        credentials.clone(),
    ));
    let metadata = IcebergTableMetadata::load_from_store(&store, &metadata_location)?;
    let table_dir =
        derive_local_table_dir(&local_iceberg_path(&metadata_location), &metadata.location);
    Ok(LoadedLocationMetadata {
        metadata_location,
        table_dir,
        metadata,
        store: Some(store),
    })
}

struct IcebergOpenContext {
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    name: String,
    pub(crate) table_dir: PathBuf,
    metadata: IcebergTableMetadata,
    selector: IcebergSnapshotSelector,
    allowed_keys: Option<HashSet<String>>,
    for_compaction: bool,
    store: Option<Arc<dyn ObjectStore>>,
    storage_credentials: crate::credentials::StorageCredentials,
}

impl IcebergTableSource {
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_local_metadata_at_for_host(host, io, name, table_dir, metadata, selector)
    }

    pub(crate) fn open_local_metadata_at_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: String,
        table_dir: PathBuf,
        metadata: IcebergTableMetadata,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        Self::from_metadata_filtered(IcebergOpenContext {
            host,
            io,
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_for_host(host, io, name, table_dir, snapshot_id)
    }

    /// Opens an Apache Iceberg table resolved against `host` and `io`.
    pub fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_at_for_host(host, io, name, table_dir, selector)
    }

    /// Opens an Apache Iceberg table from a local directory or `*.metadata.json` file at a
    /// specific [`IcebergSnapshotSelector`] (current, snapshot ID, or UTC timestamp in ms).
    pub fn open_at(
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_at_for_host(host, io, name, table_dir, selector)
    }

    /// Opens an Apache Iceberg table at `selector` resolved against `host` and `io`.
    pub fn open_at_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let p = table_dir.as_ref();
        let p = host
            .absolute_path(p)
            .map_err(|e| crate::local_access_error(p, e))?;
        if p.is_file()
            && p.extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("json"))
        {
            return Self::open_metadata_file_at_for_host(host, io, name, p, selector);
        }
        let table_dir = p;
        let (_, meta_path) =
            metadata::find_latest_metadata_file_with_version(&table_dir.join("metadata"))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let mut table = Self::open_local_metadata_at_for_host(
            host,
            io,
            name.into(),
            table_dir,
            metadata,
            selector,
        )?;
        table.metadata_location = Some(meta_path.to_string_lossy().into_owned());
        Ok(table)
    }

    pub fn open_metadata_file_at(
        name: impl Into<String>,
        meta_path: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_metadata_file_at_for_host(host, io, name, meta_path, selector)
    }

    pub fn open_metadata_file_at_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        meta_path: impl AsRef<Path>,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Self, IoError> {
        let meta_path = meta_path.as_ref();
        let meta_path = host
            .absolute_path(meta_path)
            .map_err(|e| crate::local_access_error(meta_path, e))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let table_dir = derive_local_table_dir(&meta_path, &metadata.location);
        let mut table = Self::open_local_metadata_at_for_host(
            host,
            io,
            name.into(),
            table_dir,
            metadata,
            selector,
        )?;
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_location_for_host(host, io, name, location, snapshot_id, credentials)
    }

    /// Opens an Apache Iceberg table from `location` resolved against `host` and `io`.
    pub fn open_location_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_location_at_for_host(host, io, name, location, selector, credentials)
    }

    /// Opens an Apache Iceberg table from a local path or remote object-storage URI at the
    /// requested [`IcebergSnapshotSelector`].
    pub fn open_location_at(
        name: impl Into<String>,
        location: &str,
        selector: IcebergSnapshotSelector,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_location_at_for_host(host, io, name, location, selector, credentials)
    }

    /// Opens an Apache Iceberg table from `location` at `selector` resolved against `host` and
    /// `io`.
    pub fn open_location_at_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        location: &str,
        selector: IcebergSnapshotSelector,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let loaded = load_table_metadata_at_location(location, &credentials)?;
        let mut table = Self::from_metadata_filtered(IcebergOpenContext {
            host,
            io,
            name: name.into(),
            table_dir: loaded.table_dir,
            metadata: loaded.metadata,
            selector,
            allowed_keys: None,
            for_compaction: false,
            store: loaded.store,
            storage_credentials: credentials,
        })?;
        table.metadata_location = Some(loaded.metadata_location);
        Ok(table)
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
            let (_, meta_path) =
                metadata::discover_local_metadata_checked(&local_path.join("metadata"), policy)?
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::from_metadata_filtered(IcebergOpenContext {
            host,
            io,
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_with_store_for_host(
            host,
            io,
            name,
            metadata_location,
            snapshot_id,
            store,
            credentials,
        )
    }

    /// Opens an Apache Iceberg table backed by an explicit [`ObjectStore`] resolved against
    /// `host` and `io`.
    pub fn open_with_store_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        metadata_location: &str,
        snapshot_id: Option<i64>,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let selector = snapshot_id
            .map(IcebergSnapshotSelector::SnapshotId)
            .unwrap_or(IcebergSnapshotSelector::Current);
        Self::open_with_store_at_for_host(
            host,
            io,
            name,
            metadata_location,
            selector,
            store,
            credentials,
        )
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_with_store_at_for_host(
            host,
            io,
            name,
            metadata_location,
            selector,
            store,
            credentials,
        )
    }

    /// Opens an Apache Iceberg table backed by an explicit [`ObjectStore`] at `selector` resolved
    /// against `host` and `io`.
    pub fn open_with_store_at_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        name: impl Into<String>,
        metadata_location: &str,
        selector: IcebergSnapshotSelector,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let metadata = IcebergTableMetadata::load_from_store(&store, metadata_location)?;
        Self::open_loaded_metadata_at_for_host(
            (host, io),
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
        Self::open_loaded_metadata_at_for_host(
            crate::object_store::default_host_and_io(),
            name,
            metadata_location,
            selector,
            store,
            credentials,
            metadata,
        )
    }

    pub(crate) fn open_loaded_metadata_at_for_host(
        (host, io): (Arc<goose_ir::GlobalContext>, Arc<crate::IoGlobalContext>),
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
            host,
            io,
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
        let (host, io) = crate::object_store::default_host_and_io();
        let allowed: HashSet<String> = allowed_keys
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::from_metadata_filtered(IcebergOpenContext {
            host,
            io,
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
        let (host, io) = crate::object_store::default_host_and_io();
        Self::from_metadata_filtered(IcebergOpenContext {
            host,
            io,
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
            host,
            io,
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
            host.absolute_path(&table_dir)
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
                ice_fields.push(IcebergField::new(id, name, "long", false));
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
        let delete_cache = LazyDeleteCache::new(io.container_memory());
        Ok(Self {
            host,
            io,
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
            current_schema_id: metadata.current_schema_id,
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
            delete_cache: RwLock::new(delete_cache),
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
            Self::open_with_store_at_for_host(
                Arc::clone(&self.host),
                Arc::clone(&self.io),
                name,
                location,
                selector,
                store.clone(),
                self.storage_credentials.clone(),
            )
        } else {
            Self::open_location_at_for_host(
                Arc::clone(&self.host),
                Arc::clone(&self.io),
                name,
                location,
                selector,
                self.storage_credentials.clone(),
            )
        }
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
