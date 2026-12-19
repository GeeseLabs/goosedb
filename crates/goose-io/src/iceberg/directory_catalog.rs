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

//! Named Iceberg tables in one warehouse. DDL changes the names index.
//! Snapshot commits only compare and replace the pointer for the selected table.

pub(crate) mod storage {
    //! Conditional catalog-object publication on a filesystem or in object storage.

    use std::fs::File;
    use std::fs::OpenOptions;
    use std::fs::{self};
    use std::io::ErrorKind;
    use std::io::Write;
    use std::path::Path;
    use std::path::PathBuf;

    use crate::IoError;
    use crate::LocalPathPolicy;
    use crate::OpenDalObjectStore;
    use crate::credentials::StorageCredentials;
    use crate::run_io;

    pub struct CatalogStorage {
        root: String,
        credentials: StorageCredentials,
    }

    pub struct Object {
        pub bytes: Vec<u8>,
        // Local replacements compare bytes under the object lock. Remote stores
        // compare their own revision token so a stale read cannot publish.
        etag: Option<String>,
    }

    pub(super) fn child_location(base: &str, relative: &str) -> exn::Result<String, IoError> {
        if crate::is_remote_uri(base) {
            return Ok(crate::child_uri(base, relative));
        }
        let mut path = PathBuf::from(base);
        for segment in relative.split('/').filter(|seg| !seg.is_empty()) {
            path.push(segment);
        }
        path.into_os_string()
            .into_string()
            .map_err(|_| IoError::invalid_sql("Iceberg warehouse paths must be UTF-8").into())
    }

    pub(super) fn canonical(location: &str) -> exn::Result<String, IoError> {
        if crate::is_remote_uri(location) {
            if location.contains(['?', '#'])
                || location.split('/').any(|part| matches!(part, "." | ".."))
            {
                exn::bail!(IoError::invalid_sql(
                    "Invalid Iceberg warehouse object path"
                ));
            }
            crate::canonicalize_remote_uri(location)
        } else {
            let path = LocalPathPolicy::resolve_path(&crate::local_path_from_location(location)?)?;
            path.into_os_string()
                .into_string()
                .map_err(|_| IoError::invalid_sql("Iceberg warehouse paths must be UTF-8").into())
        }
    }

    impl CatalogStorage {
        pub fn open(root: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
            credentials.location_policy().check_read_path(root)?;
            Ok(Self {
                root: canonical(root)?,
                credentials,
            })
        }

        pub fn root(&self) -> &str {
            &self.root
        }

        pub fn metadata(
            &self,
            key: &str,
        ) -> exn::Result<super::super::metadata::IcebergTableMetadata, IoError> {
            use super::super::metadata::IcebergTableMetadata;
            self.credentials.location_policy().check_read_path(key)?;
            if crate::is_remote_uri(key) {
                let store: std::sync::Arc<dyn crate::ObjectStore> = std::sync::Arc::new(
                    OpenDalObjectStore::with_credentials(self.credentials.clone()),
                );
                IcebergTableMetadata::load_from_store(&store, key)
            } else {
                IcebergTableMetadata::load_from_file(Path::new(key))
            }
        }

        pub fn check_empty_table_root(&self, root: &str) -> exn::Result<(), IoError> {
            self.credentials.location_policy().check_write_path(root)?;
            let occupied = if crate::is_remote_uri(root) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                let dir_key = format!("{root}/");
                !run_io(async move { store.list_entries(&dir_key, false).await })?.is_empty()
            } else {
                match fs::read_dir(root) {
                    Ok(mut entries) => entries.next().transpose().map_err(io_error)?.is_some(),
                    Err(error) if error.kind() == ErrorKind::NotFound => false,
                    Err(error) => return Err(io_error(error).into()),
                }
            };
            if occupied {
                exn::bail!(IoError::cas_conflict(
                    "Table directory already contains files. Use REGISTER TABLE for an existing Iceberg table"
                ));
            }
            Ok(())
        }

        pub fn write_immutable_metadata(
            &self,
            key: &str,
            bytes: Vec<u8>,
        ) -> exn::Result<(), IoError> {
            self.credentials.location_policy().check_write_path(key)?;
            if crate::is_remote_uri(key) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                let k = key.to_owned();
                return run_io(async move { store.write_if_not_exists(&k, bytes).await });
            }
            let path = Path::new(key);
            let parent = path
                .parent()
                .ok_or_else(|| IoError::invalid_sql("Missing metadata directory"))?;
            fs::create_dir_all(parent).map_err(io_error)?;
            let mut file = File::create_new(path).map_err(io_error)?;
            file.write_all(&bytes).map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
            #[cfg(unix)]
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(io_error)?;
            Ok(())
        }

        pub fn highest_metadata_version(&self, root: &str) -> exn::Result<u64, IoError> {
            use super::super::metadata;

            let dir = child_location(root, "metadata")?;
            self.credentials.location_policy().check_read_path(&dir)?;
            let names = if crate::is_remote_uri(root) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                metadata::remote_metadata_names(&store, &format!("{dir}/"))?
            } else {
                let dir = LocalPathPolicy::resolve_path(&crate::local_path_from_location(&dir)?)?;
                let policy = LocalPathPolicy::Confined {
                    roots: vec![dir.clone()],
                };
                metadata::local_metadata_names(&dir, &policy)?
            };
            Ok(names
                .iter()
                .filter_map(|name| metadata::physical_metadata_version(name))
                .max()
                .unwrap_or(0))
        }

        pub fn discover_metadata(
            &self,
            root: &str,
        ) -> exn::Result<(String, super::super::metadata::IcebergTableMetadata), IoError> {
            use super::super::metadata::discover_local_metadata_checked;
            use super::super::metadata::find_latest_metadata_location_in_store;
            self.credentials.location_policy().check_read_path(root)?;
            if crate::is_remote_uri(root) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                return find_latest_metadata_location_in_store(&store, root)?
                    .map(|(_, path, metadata)| (path, metadata))
                    .ok_or_else(|| {
                        IoError::table_not_found("No Iceberg metadata in table directory").into()
                    });
            }
            let dir = LocalPathPolicy::resolve_path(
                &crate::local_path_from_location(root)?.join("metadata"),
            )?;
            let policy = LocalPathPolicy::Confined {
                roots: vec![dir.clone()],
            };
            let (_, file) = discover_local_metadata_checked(&dir, &policy)?.ok_or_else(|| {
                IoError::table_not_found("No Iceberg metadata in table directory")
            })?;
            let file = canonical(
                file.to_str()
                    .ok_or_else(|| IoError::invalid_sql("Invalid Iceberg metadata path"))?,
            )?;
            let metadata = self.metadata(&file)?;
            Ok((file, metadata))
        }

        pub(super) fn object(&self, relative: &str) -> exn::Result<String, IoError> {
            // All callers use internal relative keys. Checking the final location
            // also protects local warehouses containing pre-existing symbolic links.
            let key = child_location(&self.root, &format!("_goose_catalog/{relative}"))?;
            let resolved = canonical(&key)?;
            if resolved != key {
                exn::bail!(IoError::access_denied(
                    "Catalog control files must be inside the warehouse"
                ));
            }
            Ok(resolved)
        }

        pub fn get(&self, relative: &str) -> exn::Result<Option<Object>, IoError> {
            let key = self.object(relative)?;
            self.credentials.location_policy().check_read_path(&key)?;
            if !crate::is_remote_uri(&key) {
                return read_local(&key);
            }
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            match run_io(async move { store.read_all(&key).await }) {
                Ok(bytes) => Ok(Some(Object {
                    bytes: bytes.to_vec(),
                    etag: None,
                })),
                Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => Ok(None),
                Err(error) => Err(error),
            }
        }

        pub fn get_for_update(&self, relative: &str) -> exn::Result<Option<Object>, IoError> {
            self.read_for_update(self.object(relative)?)
        }

        fn read_for_update(&self, key: String) -> exn::Result<Option<Object>, IoError> {
            self.credentials.location_policy().check_read_path(&key)?;
            if crate::is_remote_uri(&key) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                let st_etag = store.clone();
                let k_etag = key.clone();
                let Some(etag) = run_io(async move { st_etag.write_etag(&k_etag).await })? else {
                    return Ok(None);
                };
                let etag_c = etag.clone();
                let bytes = run_io(async move { store.read_if_match(&key, &etag_c).await })?;
                return Ok(Some(Object {
                    bytes: bytes.to_vec(),
                    etag: Some(etag),
                }));
            }
            read_local(&key)
        }

        pub fn replace(
            &self,
            relative: &str,
            expected: Option<&Object>,
            bytes: Vec<u8>,
        ) -> exn::Result<(), IoError> {
            self.replace_object(self.object(relative)?, expected, bytes)
        }

        pub fn publish_hint(
            &self,
            root: &str,
            filename: &str,
            version: u64,
        ) -> exn::Result<(), IoError> {
            let root = canonical(root)?;
            let key = child_location(&root, "metadata/version-hint.text")?;
            if canonical(&key)? != key {
                exn::bail!(IoError::access_denied("Invalid Iceberg version hint path"));
            }
            // A later catalog commit may finish its hint first. Retry a race only
            // while the object is advancing, never a persistent precondition failure.
            let mut current = self.read_for_update(key.clone())?;
            loop {
                if let Some(previous) = current
                    .as_ref()
                    .and_then(|object| std::str::from_utf8(&object.bytes).ok())
                    .and_then(super::super::metadata::catalog_metadata_version)
                    && previous >= version
                {
                    return Ok(());
                }
                match self.replace_object(
                    key.clone(),
                    current.as_ref(),
                    filename.as_bytes().to_vec(),
                ) {
                    Err(error) if error.code == goose_ir::ErrorCode::CasConflict => {
                        let observed = self.read_for_update(key.clone())?;
                        if observed.as_ref().map(|o| &o.bytes) == current.as_ref().map(|o| &o.bytes)
                        {
                            return Err(error);
                        }
                        current = observed;
                    }
                    result => return result,
                }
            }
        }

        fn replace_object(
            &self,
            key: String,
            expected: Option<&Object>,
            bytes: Vec<u8>,
        ) -> exn::Result<(), IoError> {
            self.credentials.location_policy().check_write_path(&key)?;
            if crate::is_remote_uri(&key) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                return match expected {
                    Some(previous) => {
                        let etag = previous
                            .etag
                            .as_deref()
                            .ok_or_else(|| IoError::internal("Missing catalog object revision"))?
                            .to_owned();
                        run_io(async move { store.write_if_match(&key, &etag, bytes).await })
                    }
                    None => run_io(async move { store.write_if_not_exists(&key, bytes).await }),
                };
            }
            let path = Path::new(&key);
            let (parent, _lock) = lock_local_object(&key)?;
            let current = match fs::read(path) {
                Ok(bytes) => Some(bytes),
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                Err(e) => return Err(io_error(e).into()),
            };
            if current.as_deref() != expected.map(|o| o.bytes.as_slice()) {
                exn::bail!(IoError::cas_conflict(
                    "Iceberg catalog object changed before commit"
                ));
            }
            let temp = parent.join(format!(".pending-{}", crate::new_run_id()));
            let mut file = File::create_new(&temp).map_err(io_error)?;
            let result = (|| {
                file.write_all(&bytes)?;
                file.sync_all()?;
                drop(file);
                fs::rename(&temp, path)?;
                #[cfg(unix)]
                File::open(parent)?.sync_all()?;
                Ok(())
            })();
            if result.is_err() {
                let _ = fs::remove_file(&temp);
            }
            result.map_err(|e| io_error(e).into())
        }

        /// Removes an object that still holds `expected`. A missing object is already removed.
        ///
        /// A local object is compared and removed under its lock. Object storage has no
        /// conditional delete, so the revision is compared first and a replacement published
        /// between the two requests is removed with it.
        pub fn delete(&self, relative: &str, expected: &Object) -> exn::Result<(), IoError> {
            let key = self.object(relative)?;
            self.credentials.location_policy().check_write_path(&key)?;
            if crate::is_remote_uri(&key) {
                let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
                let probe = store.clone();
                let probe_key = key.clone();
                let Some(current) = run_io(async move { probe.write_etag(&probe_key).await })?
                else {
                    return Ok(());
                };
                if expected.etag.as_deref() != Some(current.as_str()) {
                    exn::bail!(IoError::cas_conflict(
                        "Iceberg catalog object changed before commit"
                    ));
                }
                return match run_io(async move { store.delete_object(&key).await }) {
                    Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => Ok(()),
                    result => result,
                };
            }
            let path = Path::new(&key);
            let (parent, _lock) = lock_local_object(&key)?;
            match fs::read(path) {
                Ok(bytes) if bytes == expected.bytes => {}
                Ok(_) => exn::bail!(IoError::cas_conflict(
                    "Iceberg catalog object changed before commit"
                )),
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(io_error(e).into()),
            }
            fs::remove_file(path).map_err(io_error)?;
            #[cfg(unix)]
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(io_error)?;
            #[cfg(not(unix))]
            let _ = parent;
            Ok(())
        }
    }

    /// Holds the advisory lock that serializes conditional updates of one local object,
    /// creating its parent directory. Returns the parent directory with the lock.
    fn lock_local_object(key: &str) -> exn::Result<(&Path, File), IoError> {
        let parent = Path::new(key)
            .parent()
            .ok_or_else(|| IoError::invalid_sql("Missing catalog parent directory"))?;
        fs::create_dir_all(parent).map_err(io_error)?;
        let lock_path = format!("{key}.lock");
        if canonical(&lock_path)? != lock_path {
            exn::bail!(IoError::access_denied("Invalid Iceberg lock path"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(io_error)?;
        lock.lock().map_err(io_error)?;
        Ok((parent, lock))
    }

    fn read_local(key: &str) -> exn::Result<Option<Object>, IoError> {
        match fs::read(key) {
            Ok(bytes) => Ok(Some(Object { bytes, etag: None })),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_error(e).into()),
        }
    }

    fn io_error(e: std::io::Error) -> IoError {
        IoError::internal(format!("Iceberg catalog storage operation failed: {e}"))
    }
}

use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::LoadedView;
use goose_iceberg_catalog::Namespace;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::TableIdent;
use goose_iceberg_spec::ViewMetadata;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use storage::CatalogStorage;
use storage::Object;
use storage::canonical;
use storage::child_location;

use super::rest_client::TableIdentifier;
use crate::IoError;
use crate::credentials::StorageCredentials;

/// An index entry survives renames. A new table at an old name gets a fresh ID.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NamedTable {
    pub identifier: TableIdentifier,
    pub location: String,
    pub table_uuid: String,
}

/// The names index is the single publication point for table and view names, so a table and
/// a view can never share an identifier.
#[derive(Default, Deserialize, Serialize)]
struct Names {
    generation: u64,
    tables: Vec<NamedTable>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    views: Vec<TableIdentifier>,
}

/// A metadata location and revision pinned together at planning time.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TableRevision {
    pub metadata_location: String,
    pub commit_id: String,
    generation: u64,
    parent: Option<String>,
    dropped: bool,
}

/// A directory catalog uses one conditional publication point per Iceberg table.
pub struct DirectoryCatalog {
    pub(crate) store: CatalogStorage,
}

const NAMES: &str = "names.json";

impl DirectoryCatalog {
    pub fn open(warehouse: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        Ok(Self {
            store: CatalogStorage::open(warehouse, credentials)?,
        })
    }

    /// Computes a portable warehouse child for each identifier component.
    pub fn default_location(warehouse: &str, id: &TableIdentifier) -> String {
        let sep = if crate::is_remote_uri(warehouse) {
            '/'
        } else {
            std::path::MAIN_SEPARATOR
        };
        let mut path = warehouse.trim_end_matches(['/', '\\']).to_owned();
        for component in id.namespace.iter().chain([&id.name]) {
            path.push(sep);
            push_escaped(&mut path, &location_key(component));
        }
        path
    }

    /// Validates the physical target before any worker stages files at this location.
    pub fn bind_write(
        &self,
        id: &TableIdentifier,
        location: &str,
        replace: bool,
    ) -> exn::Result<goose_ir::plan::IcebergCatalogWrite, IoError> {
        check_name(id)?;
        let location = canonical(location)?;
        self.check_write_root(&location)?;
        let base = match self.lookup(id)? {
            Some((entry, head)) if replace && entry.location == location => {
                Some((head.commit_id, head.metadata_location))
            }
            Some(_) => exn::bail!(IoError::cas_conflict(
                "Table already exists at its registered location"
            )),
            None => {
                if self.index()?.views.iter().any(|view| same_name(view, id)) {
                    return Err(view_error(&CatalogError::AlreadyExists(label(id))));
                }
                let key = location_key(&location);
                for entry in self.entries()? {
                    if intersects(&key, &location_key(&entry.location))
                        && !self.read_head(&entry)?.dropped
                    {
                        exn::bail!(IoError::cas_conflict(format!(
                            "Location already registered to {}",
                            entry.identifier.name
                        )));
                    }
                }
                self.store.check_empty_table_root(&location)?;
                None
            }
        };
        Ok(goose_ir::plan::IcebergCatalogWrite {
            kind: goose_ir::plan::IcebergCatalogKind::Directory,
            warehouse: self.store.root().to_owned(),
            namespace: id.namespace.clone(),
            name: id.name.clone(),
            base,
        })
    }

    fn check_write_root(&self, root: &str) -> exn::Result<(), IoError> {
        self.check_warehouse_location(root)?;
        for child in ["metadata", "data"] {
            let candidate = child_location(root, child)?;
            if canonical(&candidate)? != candidate {
                exn::bail!(IoError::access_denied(
                    "Catalog table data and metadata directories must stay under the registered root"
                ));
            }
        }
        Ok(())
    }

    pub fn tables(&self) -> exn::Result<Vec<NamedTable>, IoError> {
        let mut visible = Vec::new();
        for entry in self.entries()? {
            if !self.read_head(&entry)?.dropped {
                visible.push(entry);
            }
        }
        Ok(visible)
    }

    fn entries(&self) -> exn::Result<Vec<NamedTable>, IoError> {
        Ok(self.index()?.tables)
    }

    fn index(&self) -> exn::Result<Names, IoError> {
        Ok(self
            .store
            .get(NAMES)?
            .as_ref()
            .map(decode::<Names>)
            .transpose()?
            .unwrap_or_default())
    }

    fn names(&self) -> exn::Result<(Option<Object>, Names), IoError> {
        let object = self.store.get_for_update(NAMES)?;
        let names = object.as_ref().map(decode).transpose()?.unwrap_or_default();
        Ok((object, names))
    }

    /// Registers an existing table root or pins an explicitly named metadata revision.
    /// The supplied metadata identifies the physical table, including for imports.
    pub fn register(
        &self,
        identifier: TableIdentifier,
        source: &str,
    ) -> exn::Result<NamedTable, IoError> {
        check_name(&identifier)?;
        let source = canonical(source)?;
        self.check_warehouse_location(&source)?;
        let (metadata_location, metadata) = if source.ends_with(".metadata.json") {
            (source.clone(), self.store.metadata(&source)?)
        } else {
            let (path, metadata) = self.store.discover_metadata(&source)?;
            self.check_warehouse_location(&path)?;
            if canonical(&metadata.location)? != source {
                exn::bail!(IoError::invalid_sql(
                    "Iceberg metadata belongs to another table root"
                ));
            }
            (path, metadata)
        };
        let location = canonical(&metadata.location)?;
        self.check_warehouse_location(&location)?;
        check_metadata_location(&location, &metadata_location)?;
        let table = NamedTable {
            identifier,
            location,
            table_uuid: metadata.table_uuid,
        };
        check_id(&table.table_uuid)?;
        let (before, mut names) = self.names()?;
        if names
            .views
            .iter()
            .any(|view| same_name(view, &table.identifier))
        {
            return Err(view_error(&CatalogError::AlreadyExists(label(
                &table.identifier,
            ))));
        }
        let folded = location_key(&table.location);
        let mut retired = Vec::new();
        for existing in &names.tables {
            let same_name = same_name(&existing.identifier, &table.identifier);
            let same_uuid = existing.table_uuid == table.table_uuid;
            if !same_name && !same_uuid && !intersects(&location_key(&existing.location), &folded) {
                continue;
            }
            let head = self.read_head(existing)?;
            if head.dropped && !same_uuid {
                // DROP froze this UUID before it could unlink the name. This
                // names-index CAS can finish that unlink and publish the new UUID.
                retired.push(existing.table_uuid.clone());
                continue;
            }
            if same_name && same_uuid && existing.location == table.location && !head.dropped {
                return Ok(existing.clone());
            }
            exn::bail!(IoError::cas_conflict(format!(
                "Name or location already registered to {}",
                existing.identifier.name
            )));
        }
        names.tables.retain(|t| !retired.contains(&t.table_uuid));
        let initial = TableRevision {
            metadata_location,
            commit_id: crate::new_run_id(),
            generation: 0,
            parent: None,
            dropped: false,
        };
        let pointer = pointer_key(&table)?;
        if let Err(error) = self.store.replace(&pointer, None, encode(&initial)?) {
            // A previous attempt may have initialized this UUID, then lost the
            // independent names-index race. Reuse its initial metadata pin.
            let existing = self
                .store
                .get(&pointer)?
                .as_ref()
                .map(decode::<TableRevision>)
                .transpose()?;
            if !existing.is_some_and(|p| {
                p.generation == 0 && !p.dropped && p.metadata_location == initial.metadata_location
            }) {
                return Err(error);
            }
        }
        names.tables.push(table.clone());
        if let Err(error) = self.publish_names(before.as_ref(), &mut names) {
            // A successful conditional write can lose its response.
            let observed = self.lookup(&table.identifier)?;
            if !observed.is_some_and(|(entry, _)| {
                entry.table_uuid == table.table_uuid && entry.location == table.location
            }) {
                return Err(error);
            }
        }
        Ok(table)
    }

    pub fn lookup(
        &self,
        identifier: &TableIdentifier,
    ) -> exn::Result<Option<(NamedTable, TableRevision)>, IoError> {
        let Some(table) = self
            .entries()?
            .into_iter()
            .find(|t| same_name(&t.identifier, identifier))
        else {
            return Ok(None);
        };
        let head = self.read_head(&table)?;
        self.check_warehouse_location(&table.location)?;
        self.check_warehouse_location(&canonical(&head.metadata_location)?)?;
        check_metadata_location(&table.location, &head.metadata_location)?;
        Ok((!head.dropped).then_some((table, head)))
    }

    pub fn rename(&self, old: &NamedTable, name: TableIdentifier) -> exn::Result<(), IoError> {
        check_name(&name)?;
        let (before, mut names) = self.names()?;
        if names.views.iter().any(|view| same_name(view, &name))
            || names
                .tables
                .iter()
                .any(|t| same_name(&t.identifier, &name) && t.table_uuid != old.table_uuid)
        {
            exn::bail!(IoError::cas_conflict(format!(
                "Table {} already exists",
                name.name
            )));
        }
        let entry = names
            .tables
            .iter_mut()
            .find(|t| t.table_uuid == old.table_uuid)
            .ok_or_else(|| IoError::cas_conflict("Table was renamed or dropped"))?;
        let head = self.read_head(entry)?;
        if head.dropped {
            exn::bail!(IoError::cas_conflict("Table is being dropped"));
        }
        if same_name(&entry.identifier, &name) {
            return Ok(());
        }
        if !same_name(&entry.identifier, &old.identifier) {
            exn::bail!(IoError::cas_conflict("Table was renamed"));
        }
        entry.identifier = name;
        self.publish_names(before.as_ref(), &mut names)
    }

    pub fn commit(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        metadata_location: &str,
        commit_id: &str,
    ) -> exn::Result<TableRevision, IoError> {
        let location = canonical(metadata_location)?;
        self.check_warehouse_location(&location)?;
        check_metadata_location(&table.location, &location)?;
        let metadata = self.store.metadata(&location)?;
        if metadata.table_uuid != table.table_uuid
            || canonical(&metadata.location)? != table.location
        {
            exn::bail!(IoError::invalid_sql(
                "Iceberg metadata belongs to a different table"
            ));
        }
        self.advance(table, base, location, commit_id, false)
    }

    pub fn drop_table(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        commit_id: &str,
    ) -> exn::Result<(), IoError> {
        self.advance(table, base, base.metadata_location.clone(), commit_id, true)?;
        let (before, mut names) = self.names()?;
        let Some(index) = names
            .tables
            .iter()
            .position(|t| t.table_uuid == table.table_uuid)
        else {
            return Ok(());
        };
        names.tables.remove(index);
        self.publish_names(before.as_ref(), &mut names)
    }

    pub(crate) fn advance(
        &self,
        table: &NamedTable,
        base: &TableRevision,
        location: String,
        commit_id: &str,
        dropped: bool,
    ) -> exn::Result<TableRevision, IoError> {
        check_id(commit_id)?;
        let (before, head) = self.head(table)?;
        let next = TableRevision {
            metadata_location: location,
            commit_id: commit_id.to_owned(),
            generation: base
                .generation
                .checked_add(1)
                .ok_or_else(|| IoError::internal("Iceberg pointer generation exhausted"))?,
            parent: Some(base.commit_id.clone()),
            dropped,
        };
        if head != *base {
            if self.published(table, head, &next)? {
                return Ok(next);
            }
            exn::bail!(IoError::cas_conflict(
                "Iceberg table pointer changed before commit"
            ));
        }
        if base.dropped
            || commit_id == base.commit_id
            || self.store.get(&history_key(table, commit_id)?)?.is_some()
        {
            exn::bail!(IoError::cas_conflict(
                "Inactive Iceberg table or reused commit identifier"
            ));
        }
        // Preserve the parent *before* replacing the head. Children racing from
        // the same read pin write the same immutable record.
        let history = history_key(table, &base.commit_id)?;
        if let Err(e) = self.store.replace(&history, None, encode(base)?)
            && self
                .store
                .get(&history)?
                .as_ref()
                .map(decode::<TableRevision>)
                .transpose()?
                .as_ref()
                != Some(base)
        {
            return Err(e);
        }
        match self
            .store
            .replace(&pointer_key(table)?, Some(&before), encode(&next)?)
        {
            Ok(()) => Ok(next),
            Err(e) => {
                if self.published(table, self.read_head(table)?, &next)? {
                    Ok(next)
                } else {
                    Err(e)
                }
            }
        }
    }

    fn published(
        &self,
        table: &NamedTable,
        mut observed: TableRevision,
        proposed: &TableRevision,
    ) -> exn::Result<bool, IoError> {
        while observed.generation > proposed.generation {
            let parent = observed
                .parent
                .as_deref()
                .ok_or_else(|| IoError::data_corruption("Missing Iceberg parent commit"))?;
            let object = self
                .store
                .get(&history_key(table, parent)?)?
                .ok_or_else(|| IoError::data_corruption("Missing Iceberg commit record"))?;
            let record: TableRevision = decode(&object)?;
            if record.commit_id != parent
                || record.generation.checked_add(1) != Some(observed.generation)
            {
                exn::bail!(IoError::data_corruption("Invalid Iceberg commit history"));
            }
            observed = record;
        }
        Ok(&observed == proposed)
    }

    fn read_head(&self, table: &NamedTable) -> exn::Result<TableRevision, IoError> {
        let object = self.store.get(&pointer_key(table)?)?.ok_or_else(|| {
            IoError::data_corruption("Registered Iceberg table has no current pointer")
        })?;
        decode(&object)
    }

    fn head(&self, table: &NamedTable) -> exn::Result<(Object, TableRevision), IoError> {
        let object = self
            .store
            .get_for_update(&pointer_key(table)?)?
            .ok_or_else(|| {
                IoError::data_corruption("Registered Iceberg table has no current pointer")
            })?;
        let head = decode(&object)?;
        Ok((object, head))
    }

    fn publish_names(
        &self,
        before: Option<&Object>,
        names: &mut Names,
    ) -> exn::Result<(), IoError> {
        names.generation = names
            .generation
            .checked_add(1)
            .ok_or_else(|| IoError::internal("Iceberg names generation exhausted"))?;
        self.store.replace(NAMES, before, encode(names)?)
    }

    fn check_warehouse_location(&self, location: &str) -> exn::Result<(), IoError> {
        let invalid = if crate::is_remote_uri(self.store.root()) {
            let root = self.store.root().trim_end_matches('/');
            let relative = location
                .strip_prefix(root)
                .and_then(|s| s.strip_prefix('/'))
                .filter(|s| !s.is_empty());
            relative.is_none_or(|s| {
                s.split('/')
                    .next()
                    .is_some_and(|v| v.eq_ignore_ascii_case("_goose_catalog"))
            })
        } else {
            let relative = std::path::Path::new(location)
                .strip_prefix(std::path::Path::new(self.store.root()))
                .ok();
            relative.is_none_or(|rel| match rel.components().next() {
                Some(std::path::Component::Normal(first)) => first
                    .to_str()
                    .is_some_and(|v| v.eq_ignore_ascii_case("_goose_catalog")),
                _ => true,
            })
        };
        if invalid {
            exn::bail!(IoError::invalid_sql(
                "Table location must be inside the Iceberg warehouse and outside its catalog directory"
            ));
        }
        Ok(())
    }
}

/// Iceberg views. A view's definition is one catalog object at
/// `_goose_catalog/views/<namespace>/<name>.json` holding its View Spec v1 metadata. Its
/// name is published in the names index before the definition is written and removed after
/// the definition is deleted, so the index decides every create and drop race.
///
/// A view's concurrency token is the BLAKE3 digest of its stored metadata. Replacement checks
/// the caller's token and then conditionally replaces the object: locally by comparing bytes
/// under the object lock, in object storage by the object's revision.
impl DirectoryCatalog {
    pub fn create_view(
        &self,
        id: &TableIdentifier,
        request: CreateViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = view_ident(id)?;
        let key = view_key(id)?;
        let location = match &request.location {
            Some(location) => {
                let location = canonical(location)?;
                self.check_warehouse_location(&location)?;
                location
            }
            None => Self::default_location(self.store.root(), id),
        };
        let metadata = ViewMetadata::create(
            super::writer::prepare::new_table_uuid(),
            location,
            request.schema,
            request.representations,
            request.default_catalog,
            request.default_namespace,
            request.properties,
            request.timestamp_ms,
        )
        .map_err(invalid_view)?;
        let bytes = metadata.to_bytes().map_err(invalid_view)?;

        let (before, mut names) = self.names()?;
        if names.views.iter().any(|view| same_name(view, id)) || self.has_table(&names, id)? {
            return Err(view_error(&CatalogError::AlreadyExists(label(id))));
        }
        names.views.push(id.clone());
        self.publish_names(before.as_ref(), &mut names)?;
        // Only the creator that published the name writes the definition. An object left by an
        // interrupted drop is replaced.
        let written = self
            .store
            .get_for_update(&key)
            .and_then(|current| self.store.replace(&key, current.as_ref(), bytes.clone()));
        if let Err(error) = written {
            let _ = self.unlink_view(id);
            return Err(error);
        }
        Ok(LoadedView {
            ident,
            metadata,
            etag: Some(view_etag(&bytes)),
            metadata_location: Some(self.store.object(&key)?),
        })
    }

    /// Loads a view, or `None` when no view has this name.
    pub fn load_view(&self, id: &TableIdentifier) -> exn::Result<Option<LoadedView>, IoError> {
        let ident = view_ident(id)?;
        let key = view_key(id)?;
        if !self.index()?.views.iter().any(|view| same_name(view, id)) {
            return Ok(None);
        }
        let Some(object) = self.store.get(&key)? else {
            return Ok(None);
        };
        let metadata = ViewMetadata::parse(&object.bytes).map_err(corrupt_view)?;
        Ok(Some(LoadedView {
            ident,
            metadata,
            etag: Some(view_etag(&object.bytes)),
            metadata_location: Some(self.store.object(&key)?),
        }))
    }

    /// Appends a new version to a view, keeping every earlier version.
    pub fn replace_view(
        &self,
        id: &TableIdentifier,
        request: ReplaceViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = view_ident(id)?;
        let key = view_key(id)?;
        let current = match self.store.get_for_update(&key)? {
            Some(object) if self.index()?.views.iter().any(|view| same_name(view, id)) => object,
            _ => return Err(view_error(&CatalogError::NotFound(label(id)))),
        };
        let etag = view_etag(&current.bytes);
        let conflict = |expected: &str| {
            view_error(&CatalogError::CommitConflict {
                resource: label(id),
                detail: format!("expected etag {expected}"),
            })
        };
        if let Some(expected) = request.expected_etag.as_deref()
            && expected != etag
        {
            return Err(conflict(expected));
        }
        let prior = ViewMetadata::parse(&current.bytes).map_err(corrupt_view)?;
        let next = prior
            .replace(
                request.schema,
                request.representations,
                request.default_catalog,
                request.default_namespace,
                request.properties,
                request.timestamp_ms,
            )
            .map_err(invalid_view)?;
        next.validate_transition(&prior).map_err(invalid_view)?;
        let bytes = next.to_bytes().map_err(invalid_view)?;
        match self.store.replace(&key, Some(&current), bytes.clone()) {
            Err(error) if error.code == goose_ir::ErrorCode::CasConflict => {
                return Err(conflict(etag.as_str()));
            }
            result => result?,
        }
        Ok(LoadedView {
            ident,
            metadata: next,
            etag: Some(view_etag(&bytes)),
            metadata_location: Some(self.store.object(&key)?),
        })
    }

    pub fn drop_view(&self, id: &TableIdentifier) -> exn::Result<(), IoError> {
        let key = view_key(id)?;
        if !self.index()?.views.iter().any(|view| same_name(view, id)) {
            return Err(view_error(&CatalogError::NotFound(label(id))));
        }
        // Delete the definition while the name is still published. A concurrent create of
        // the same name must first publish it, so this drop cannot delete its definition.
        if let Some(current) = self.store.get_for_update(&key)? {
            self.store.delete(&key, &current)?;
        }
        self.unlink_view(id)
    }

    /// All view identifiers, including namespaces with no tables.
    pub fn list_all_views(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut entries: Vec<_> = self
            .index()?
            .views
            .into_iter()
            .map(|id| (id.namespace, id.name))
            .collect();
        entries.sort();
        Ok(entries)
    }

    /// Names of the views directly in `namespace`, sorted.
    pub fn list_views(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let mut views: Vec<String> = self
            .index()?
            .views
            .into_iter()
            .filter(|view| view.namespace == namespace)
            .map(|view| view.name)
            .collect();
        views.sort();
        Ok(views)
    }

    fn unlink_view(&self, id: &TableIdentifier) -> exn::Result<(), IoError> {
        let (before, mut names) = self.names()?;
        let count = names.views.len();
        names.views.retain(|view| !same_name(view, id));
        if names.views.len() == count {
            return Ok(());
        }
        self.publish_names(before.as_ref(), &mut names)
    }

    fn has_table(&self, names: &Names, id: &TableIdentifier) -> exn::Result<bool, IoError> {
        for table in names.tables.iter().filter(|t| same_name(&t.identifier, id)) {
            if !self.read_head(table)?.dropped {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub(super) fn pinned_write_metadata(
    root: &str,
    metadata: &str,
    credentials: &StorageCredentials,
) -> exn::Result<super::metadata::IcebergTableMetadata, IoError> {
    let root = canonical(root)?;
    let path = canonical(metadata)?;
    check_metadata_location(&root, &path)?;
    CatalogStorage::open(&root, credentials.clone())?.metadata(&path)
}

pub(crate) mod test_internal {
    use super::*;

    pub(super) struct DirectoryCatalogCommit {
        pub(super) catalog: DirectoryCatalog,
        pub(super) identifier: TableIdentifier,
        pub(super) root: String,
        pub(super) previous: Option<(NamedTable, TableRevision)>,
    }

    pub(super) enum CatalogCommitInner {
        Directory(Box<DirectoryCatalogCommit>),
        S3Cas(Box<super::super::s3_cas_catalog::S3CasCatalogCommit>),
    }

    pub struct CatalogCommit {
        pub(super) inner: CatalogCommitInner,
        pub(super) write_origin: goose_ir::WriteOriginWire,
    }
}
pub(crate) use test_internal::CatalogCommit;
use test_internal::CatalogCommitInner;
use test_internal::DirectoryCatalogCommit;

impl CatalogCommit {
    pub fn open(
        target: &goose_ir::plan::IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if target.kind == goose_ir::plan::IcebergCatalogKind::S3Cas {
            let commit =
                super::s3_cas_catalog::S3CasCatalogCommit::open(target, location, credentials)?;
            return Ok(Self {
                inner: CatalogCommitInner::S3Cas(Box::new(commit)),
                write_origin: goose_ir::WriteOriginWire::Adhoc,
            });
        }
        let catalog = DirectoryCatalog::open(&target.warehouse, credentials.clone())?;
        let identifier = TableIdentifier {
            namespace: target.namespace.clone(),
            name: target.name.clone(),
        };
        let root = canonical(location)?;
        catalog.check_write_root(&root)?;
        let previous = catalog.lookup(&identifier)?;
        let matches = match (&previous, &target.base) {
            (None, None) => true,
            (Some((entry, head)), Some((id, metadata))) => {
                entry.location == root
                    && head.commit_id == *id
                    && head.metadata_location == *metadata
            }
            _ => false,
        };
        if !matches {
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog table changed since binding"
            ));
        }
        Ok(Self {
            inner: CatalogCommitInner::Directory(Box::new(DirectoryCatalogCommit {
                catalog,
                identifier,
                root,
                previous,
            })),
            write_origin: goose_ir::WriteOriginWire::Adhoc,
        })
    }

    /// Identifies the writer. A catalog that enforces table ownership itself checks the
    /// published metadata against this origin; the default is an ad-hoc writer.
    pub fn with_write_origin(mut self, origin: &goose_ir::WriteOriginWire) -> Self {
        self.write_origin = origin.clone();
        self
    }

    pub fn existing(
        &self,
    ) -> exn::Result<Option<(u64, String, super::metadata::IcebergTableMetadata)>, IoError> {
        match &self.inner {
            CatalogCommitInner::S3Cas(commit) => commit.existing(),
            CatalogCommitInner::Directory(dir) => dir
                .previous
                .as_ref()
                .map(|(_, head)| {
                    let meta = dir.catalog.store.metadata(&head.metadata_location)?;
                    let uri = if crate::is_remote_uri(&head.metadata_location) {
                        head.metadata_location.clone()
                    } else {
                        super::metadata::path_to_file_uri(std::path::Path::new(
                            &head.metadata_location,
                        ))?
                    };
                    let filename = uri.rsplit('/').next().unwrap_or_default();
                    // The catalog may pin an older snapshot. Keep its contents and lineage,
                    // but allocate the next filename above every physical revision.
                    let pinned = super::metadata::physical_metadata_version(filename)
                        .unwrap_or(head.generation.saturating_add(1));
                    let highest = dir.catalog.store.highest_metadata_version(&dir.root)?;
                    Ok((pinned.max(highest), uri, meta))
                })
                .transpose(),
        }
    }

    pub fn publish(
        &self,
        commit_id: &str,
        version: u64,
        bytes: Vec<u8>,
    ) -> exn::Result<String, IoError> {
        match &self.inner {
            CatalogCommitInner::S3Cas(commit) => commit.publish(bytes, &self.write_origin),
            CatalogCommitInner::Directory(dir) => {
                check_id(commit_id)?;
                let filename = format!("catalog-v{version}-{commit_id}.metadata.json");
                let key = child_location(&dir.root, &format!("metadata/{filename}"))?;
                dir.catalog.store.write_immutable_metadata(&key, bytes)?;
                if let Some((entry, head)) = &dir.previous {
                    dir.catalog.commit(entry, head, &key, commit_id)?;
                } else {
                    dir.catalog.register(dir.identifier.clone(), &key)?;
                }
                // A losing writer must never expose its staged metadata to path readers.
                // The catalog commit is durable. Reporting a failed write now could
                // cause a retry to append the same rows twice.
                if let Err(error) = dir
                    .catalog
                    .store
                    .publish_hint(&dir.root, &filename, version)
                {
                    log::warn!(
                        "Iceberg catalog committed but the directory hint update failed ({})",
                        error.code
                    );
                }
                Ok(key)
            }
        }
    }
}

fn same_name(a: &TableIdentifier, b: &TableIdentifier) -> bool {
    a.namespace == b.namespace && a.name == b.name
}
fn check_name(name: &TableIdentifier) -> exn::Result<(), IoError> {
    if name
        .namespace
        .iter()
        .chain([&name.name])
        .any(|s| s.is_empty() || s.contains('\0') || matches!(s.as_str(), "." | ".."))
    {
        exn::bail!(IoError::invalid_sql("Invalid Iceberg table name"));
    }
    Ok(())
}

fn label(id: &TableIdentifier) -> String {
    id.namespace
        .iter()
        .chain([&id.name])
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(".")
}

fn view_ident(id: &TableIdentifier) -> exn::Result<TableIdent, IoError> {
    check_name(id)?;
    Namespace::new(id.namespace.iter().cloned())
        .and_then(|namespace| TableIdent::new(namespace, id.name.clone()))
        .map_err(|e| IoError::invalid_sql(format!("Invalid Iceberg view name: {e}")).into())
}

/// Every namespace level and the name become one escaped path segment each.
fn view_key(id: &TableIdentifier) -> exn::Result<String, IoError> {
    check_name(id)?;
    let mut key = String::from("views");
    for component in id.namespace.iter().chain([&id.name]) {
        key.push('/');
        push_escaped(&mut key, component);
    }
    key.push_str(".json");
    Ok(key)
}

fn view_etag(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn view_error(error: &CatalogError) -> exn::Exn<IoError> {
    super::ownership::catalog_error(error).into()
}

fn invalid_view(error: anyhow::Error) -> IoError {
    IoError::invalid_sql(format!("Invalid Iceberg view: {error:#}"))
}

fn corrupt_view(error: anyhow::Error) -> IoError {
    IoError::data_corruption(format!("Invalid Iceberg view metadata: {error:#}"))
}

/// Appends `component`, keeping lowercase ASCII letters, digits, `_` and `-` and writing every
/// other byte as `~xx`. Distinct components never map to the same path segment, even on a
/// case-insensitive filesystem.
fn push_escaped(path: &mut String, component: &str) {
    for byte in component.bytes() {
        if byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-') {
            path.push(char::from(byte));
        } else {
            use std::fmt::Write;
            write!(path, "~{byte:02x}").expect("writing to a String");
        }
    }
}

fn check_id(id: &str) -> exn::Result<(), IoError> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid Iceberg table or commit identifier"
        ));
    }
    Ok(())
}

fn pointer_key(table: &NamedTable) -> exn::Result<String, IoError> {
    check_id(&table.table_uuid)?;
    Ok(format!("tables/{}/current.json", table.table_uuid))
}
fn history_key(table: &NamedTable, id: &str) -> exn::Result<String, IoError> {
    check_id(&table.table_uuid)?;
    check_id(id)?;
    Ok(format!("tables/{}/history/{id}.json", table.table_uuid))
}
fn location_key(path: &str) -> String {
    icu_normalizer::ComposingNormalizerBorrowed::new_nfc()
        .normalize(&path.to_lowercase())
        .into_owned()
}

fn intersects(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b)
            .is_some_and(|s| s.starts_with(['/', '\\']))
        || b.strip_prefix(a)
            .is_some_and(|s| s.starts_with(['/', '\\']))
}
fn check_metadata_location(root: &str, location: &str) -> exn::Result<(), IoError> {
    let inside_metadata = if crate::is_remote_uri(root) {
        location
            .strip_prefix(root)
            .and_then(|s| s.strip_prefix("/metadata/"))
            .is_some_and(|rel| !rel.is_empty())
    } else {
        std::path::Path::new(location)
            .strip_prefix(std::path::Path::new(root))
            .ok()
            .is_some_and(|rel| {
                let mut parts = rel.components();
                matches!(parts.next(), Some(std::path::Component::Normal(dir)) if dir == "metadata")
                    && parts.next().is_some()
            })
    };
    if !inside_metadata || !location.ends_with(".metadata.json") {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata file is outside the table metadata directory"
        ));
    }
    Ok(())
}
fn encode<T: Serialize>(value: &T) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(value)
        .map_err(|e| IoError::internal(format!("Cannot encode Iceberg catalog object: {e}")).into())
}
fn decode<T: DeserializeOwned>(value: &Object) -> exn::Result<T, IoError> {
    serde_json::from_slice(&value.bytes).map_err(|e| {
        IoError::data_corruption(format!("Invalid Iceberg catalog object: {e}")).into()
    })
}
