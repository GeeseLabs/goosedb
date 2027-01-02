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

//! Iceberg table CRUD, legacy local table discovery, registration, and SQL write binding.

use std::sync::Arc;

use goose_iceberg_catalog::CatalogTableEntry;
use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::LoadedGenericTable;
use goose_iceberg_catalog::s3_cas::CommittedTable;
use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_spec::TableMetadata;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use crate::IoError;
use crate::OpenDalObjectStore;
use crate::iceberg::metadata::discover_local_metadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::ownership;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::build_ident;
use crate::iceberg::s3_cas_catalog::build_namespace;
use crate::iceberg::s3_cas_catalog::commit::check_metadata_location;
use crate::iceberg::s3_cas_catalog::is_table_not_found;
use crate::iceberg::s3_cas_catalog::local;
use crate::iceberg::s3_cas_catalog::map_cas_error;
use crate::location::StorageLocation;
use crate::object_store::run_io_for_host;

impl S3CasCatalogAdapter {
    /// Creates a table as an ad-hoc writer. Declaring `goose.managed_by` requires
    /// [`Self::create_table_with_origin`] with a matching managed origin or override.
    pub fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        metadata: &TableMetadata,
    ) -> exn::Result<CommittedTable, IoError> {
        self.create_table_with_origin(namespace, name, metadata, &WriteOriginWire::Adhoc)
    }

    /// Creates a table as `origin`, enforcing the `goose.managed_by` ownership fence on the
    /// initial table metadata so ad-hoc writers cannot squat managed table ownership.
    pub fn create_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        metadata: &TableMetadata,
        origin: &WriteOriginWire,
    ) -> exn::Result<CommittedTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        goose_iceberg_catalog::check_managed_table_write(
            &ident.to_string(),
            metadata,
            &ownership::write_origin(origin),
        )
        .map_err(|err| ownership::catalog_error(&err))?;
        let created = self.with_cas_err(|inner| inner.create_table(&ident, metadata))?;
        self.unbury_if_unchanged(&ident, &created.etag);
        Ok(created)
    }

    pub fn load_table_pointer(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<(String, CatalogTablePointer)>, IoError> {
        let ident = build_ident(namespace, name)?;
        if self.with_cas_err(|inner| inner.view_exists(&ident))? {
            self.with_cas_err(|inner| inner.resolve_object(&ident))?;
            return Ok(None);
        }
        match self.inner.load_table_pointer(&ident) {
            Ok(found) => Ok(Some(found)),
            Err(err) if is_table_not_found(&err) => Ok(None),
            Err(err) => Err(map_cas_error(err)),
        }
    }

    pub fn load_table_entry(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<CatalogTableEntry>, IoError> {
        let ident = build_ident(namespace, name)?;
        if self.with_cas_err(|inner| inner.view_exists(&ident))? {
            self.with_cas_err(|inner| inner.resolve_object(&ident))?;
            return Ok(None);
        }
        match self.inner.load_table_entry(&ident) {
            Ok(entry) => Ok(Some(entry)),
            Err(err) if is_table_not_found(&err) => Ok(None),
            Err(err) => Err(map_cas_error(err)),
        }
    }

    pub fn load_generic_table(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedGenericTable>, IoError> {
        let ident = build_ident(namespace, name)?;
        match self.load_table_pointer(namespace, name)? {
            Some((etag, CatalogTablePointer::Generic(pointer))) => Ok(Some(LoadedGenericTable {
                ident,
                pointer,
                etag,
            })),
            _ => Ok(None),
        }
    }

    pub fn load_table(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedTable>, IoError> {
        match self.load_table_entry(namespace, name)? {
            Some(CatalogTableEntry::Iceberg(loaded)) => Ok(Some(loaded)),
            _ => Ok(None),
        }
    }

    /// Discover a legacy local table for reads only. A tombstone written by a drop or
    /// rename prevents its old data from being rediscovered.
    pub fn discover(&self, ns: &[String], name: &str) -> exn::Result<Option<String>, IoError> {
        if self.warehouse.is_remote()
            || ns.len() != 1
            || ns[0].starts_with(['.', '_'])
            || name.starts_with(['.', '_'])
        {
            return Ok(None);
        }
        let ident = build_ident(ns, name)?;
        let Some(paths) = self.local_entry_paths(&ident)? else {
            return Ok(None);
        };
        let root = crate::local_path_from_location(self.warehouse())?;
        let location = path_to_file_uri(&paths.table_dir)?;
        let dir = paths.table_dir.join("metadata");
        if !dir.is_dir() || paths.tombstone.exists() || paths.legacy_lock.exists() {
            return Ok(None);
        }
        self.credentials
            .location_policy()
            .check_read_path(&location)?;
        let resolved = crate::LocalPathPolicy::resolve_path(&dir)?;
        if resolved != dir || !resolved.starts_with(root) {
            exn::bail!(IoError::access_denied("Table outside warehouse"))
        }
        if let Some((_, path)) = discover_local_metadata(&dir)? {
            if path.is_symlink()
                || !path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with('v') && n.ends_with(".metadata.json"))
            {
                return Ok(None);
            }
            return path_to_file_uri(&path).map(Some);
        }
        Ok(None)
    }

    pub fn table_exists(&self, namespace: &[String], name: &str) -> exn::Result<bool, IoError> {
        let ident = build_ident(namespace, name)?;
        self.with_cas_err(|inner| inner.table_exists(&ident))
    }

    pub fn list_tables(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let ns = build_namespace(namespace)?;
        let tables = self.with_cas_err(|inner| inner.list_tables(&ns))?;
        Ok(tables.into_iter().map(|t| t.name).collect())
    }

    /// Lists `(namespace_levels, table_name)` across all namespaces in the warehouse.
    pub fn list_all_tables(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut out = self.local_tables()?;
        for ns in self.registered_namespaces()? {
            for table in self.list_tables(&ns)? {
                out.push((ns.clone(), table));
            }
        }
        Ok(out)
    }

    /// Advances a table as an ad-hoc writer. A table owned by a manager rejects the commit.
    pub fn commit_table(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: &str,
        next: &TableMetadata,
    ) -> exn::Result<CommittedTable, IoError> {
        self.commit_table_with_origin(
            namespace,
            name,
            expected_etag,
            next,
            &WriteOriginWire::Adhoc,
        )
    }

    /// Advances a table as `origin`. The catalog checks the replaced and the new metadata
    /// against the table's `goose.managed_by` owner within the conditional update.
    pub fn commit_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: &str,
        next: &TableMetadata,
        origin: &WriteOriginWire,
    ) -> exn::Result<CommittedTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.commit_table_with_origin(
                &ident,
                expected_etag,
                next,
                &ownership::write_origin(origin),
            )
        })
    }

    /// Advances a table against an already-loaded revision, skipping a redundant catalog reload
    /// before the conditional pointer write.
    pub fn commit_table_from_loaded_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        loaded: &LoadedTable,
        next: &TableMetadata,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedTable, IoError> {
        self.commit_table_from_loaded_with_options(namespace, name, loaded, next, origin, false)
    }

    pub(crate) fn commit_table_from_loaded_with_options(
        &self,
        namespace: &[String],
        name: &str,
        loaded: &LoadedTable,
        next: &TableMetadata,
        origin: &WriteOriginWire,
        strict_history_validation: bool,
    ) -> exn::Result<LoadedTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        let options = CommitOptions::new()
            .with_write_origin(ownership::write_origin(origin))
            .with_strict_history_validation(strict_history_validation);
        self.with_cas_err(|inner| {
            inner
                .commit_table_from_loaded(&ident, loaded, next, &options)
                .map_err(Into::into)
        })
    }

    pub fn drop_table(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
    ) -> exn::Result<(), IoError> {
        self.drop_table_with_origin(namespace, name, purge, &WriteOriginWire::Adhoc)
    }

    /// Drops a table after checking the caller against the current catalog metadata.
    pub fn drop_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        let (etag, pointer) = self.with_cas_err(|inner| inner.load_table_pointer(&ident))?;
        let ice_ptr = match pointer {
            CatalogTablePointer::Generic(pointer) => {
                let loaded = LoadedGenericTable {
                    ident,
                    etag,
                    pointer,
                };
                return self
                    .drop_loaded_generic_table_with_outcome(loaded, purge, origin)
                    .map(drop);
            }
            CatalogTablePointer::Iceberg(pointer) => pointer,
        };
        let write_origin = ownership::write_origin(origin);
        let raw_meta = self.with_cas_err(|inner| inner.store().get(&ice_ptr.metadata_location))?;
        let metadata = TableMetadata::parse(&raw_meta).map_err(|err| {
            IoError::data_corruption(format!(
                "Failed to parse Iceberg TableMetadata {}: {err}",
                crate::redact_uri(&ice_ptr.metadata_location)
            ))
        })?;
        goose_iceberg_catalog::check_managed_table_write(
            &ident.to_string(),
            &metadata,
            &write_origin,
        )
        .map_err(|err| ownership::catalog_error(&err))?;
        let mut purge_location_str = None;
        let mut local_purge_dir = None;
        if purge {
            let loc_str = metadata
                .json()
                .get("location")
                .and_then(|v| v.as_str())
                .ok_or_else(|| IoError::invalid_sql("Missing table location"))?;
            let location = StorageLocation::parse(loc_str)?;
            // The catalog crate compares spellings, and `s3a://` names the same objects.
            self.check_not_catalog_metadata(&location)?;
            if !location.is_remote()
                && self.check_warehouse_child(&location).is_ok()
                && let Ok(path) = crate::local_path_from_location(location.as_str())
                && path.is_dir()
            {
                local_purge_dir = Some(path);
            }
            purge_location_str = Some(loc_str.trim_end_matches('/').to_owned());
        }
        let relative = self.encoded_table_relative_path(&ident)?;
        let pointer_path = format!("{}/_catalog/tables/{relative}.json", self.warehouse);
        match self.inner.store().delete_if_match(&pointer_path, &etag) {
            Ok(goose_iceberg_catalog::ConditionalWrite::Written { .. }) => {}
            Ok(goose_iceberg_catalog::ConditionalWrite::PreconditionFailed) => {
                exn::bail!(IoError::cas_conflict(format!(
                    "Table '{ident}' changed during DROP TABLE"
                )));
            }
            Err(err) => {
                return Err(map_cas_error(err.into_uncertain()));
            }
        }
        if purge {
            if let Some(table_location) = purge_location_str {
                let prefix = format!("{table_location}/");
                let to_delete = self.with_cas_err(|inner| inner.store().list_prefix(&prefix))?;
                if !to_delete.is_empty() {
                    let _ = self.inner.store().delete_many(&to_delete);
                }
            }
            if let Some(dir) = local_purge_dir {
                local::remove_table_leftovers(&dir);
            }
            self.cleanup_purged_entry(&ident);
        }
        Ok(())
    }

    pub fn rename_table(
        &self,
        from_namespace: &[String],
        from_name: &str,
        to_namespace: &[String],
        to_name: &str,
    ) -> exn::Result<LoadedTable, IoError> {
        self.rename_table_with_origin(
            from_namespace,
            from_name,
            to_namespace,
            to_name,
            &WriteOriginWire::Adhoc,
        )
    }

    /// Renames a table after checking the caller against the current catalog metadata. The
    /// table keeps its storage location.
    pub fn rename_table_with_origin(
        &self,
        from_namespace: &[String],
        from_name: &str,
        to_namespace: &[String],
        to_name: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedTable, IoError> {
        let from = build_ident(from_namespace, from_name)?;
        let to = build_ident(to_namespace, to_name)?;
        self.verify_s3_cas_write_support()?;
        let write_origin = ownership::write_origin(origin);
        if let Some(loaded) = self.load_table(from_namespace, from_name)? {
            goose_iceberg_catalog::check_managed_table_write(
                &from.to_string(),
                &loaded.metadata,
                &write_origin,
            )
            .map_err(|err| ownership::catalog_error(&err))?;
        }
        if from != to
            && (self.table_exists(to_namespace, to_name)?
                || self.view_exists(to_namespace, to_name)?)
        {
            exn::bail!(IoError::cas_conflict(format!(
                "Table or view '{to}' already exists in catalog"
            )));
        }
        let renamed =
            self.with_cas_err(|inner| inner.rename_table_with_origin(&from, &to, &write_origin))?;
        self.unbury_if_unchanged(&to, &renamed.etag);
        Ok(renamed)
    }

    /// Registers an existing Iceberg table at `location` (table root or `.metadata.json`)
    /// into this catalog using atomic `If-None-Match: *` pointer creation.
    pub fn register_table(
        &self,
        namespace: &[String],
        name: &str,
        location: &str,
    ) -> exn::Result<CommittedTable, IoError> {
        let canonical = StorageLocation::parse_s3_warehouse(location)?;
        self.check_warehouse_child(&canonical)?;
        let store = OpenDalObjectStore::with_credentials_for_host(
            Arc::clone(&self.host),
            self.credentials.clone(),
        );
        let meta_path = if canonical.as_str().ends_with(".json") {
            canonical.into()
        } else {
            find_latest_metadata_location_in_store(&store, canonical.as_str())?
                .map(|(_, path, _)| path)
                .ok_or_else(|| IoError::table_not_found("No Iceberg metadata in table directory"))?
        };
        let key = meta_path.clone();
        let bytes = run_io_for_host(
            &self.host,
            &self.io,
            async move { store.read_all(&key).await },
        )?;
        let parsed = TableMetadata::parse(&bytes).map_err(|err| {
            IoError::data_corruption(format!(
                "Failed to parse Iceberg TableMetadata {}: {err:#}",
                crate::redact_uri(&meta_path)
            ))
        })?;
        let loc = parsed
            .json()
            .get("location")
            .and_then(|v| v.as_str())
            .ok_or_else(|| IoError::invalid_sql("Missing table location"))?;
        let root = StorageLocation::parse_s3_warehouse(loc)?;
        self.check_warehouse_child(&root)?;
        check_metadata_location(&root, &StorageLocation::parse_s3_warehouse(&meta_path)?)?;
        // Local imports must not give an existing data directory a second owner.
        // The pointer CAS below still decides races for the same identifier.
        if !root.is_remote() {
            let path = crate::local_path_from_location(root.as_str())?;
            for ns in self.registered_namespaces()? {
                for table in self.list_tables(&ns)? {
                    let Some(current) = self.load_table(&ns, &table)? else {
                        continue;
                    };
                    if ns == namespace && table == name && current.metadata.json() == parsed.json()
                    {
                        return Ok(CommittedTable {
                            ident: current.ident,
                            etag: current.etag,
                            pointer: current.pointer,
                            metadata: current.metadata,
                        });
                    }
                    let other = current
                        .metadata
                        .json()
                        .get("location")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            IoError::data_corruption("Missing registered table location")
                        })?;
                    let other = crate::local_path_from_location(other)?;
                    if path.starts_with(&other)
                        || other.starts_with(&path)
                        || current.metadata.json()["table-uuid"] == parsed.json()["table-uuid"]
                    {
                        exn::bail!(IoError::cas_conflict(
                            "Table already registered or location overlaps a registered table"
                        ))
                    }
                }
            }
        }
        self.ensure_namespace_path(namespace)?;
        // Registering an existing Iceberg table preserves whatever `goose.managed_by` owner its
        // pre-existing metadata already records; subsequent mutations still enforce the fence.
        self.create_table_with_origin(namespace, name, &parsed, &WriteOriginWire::Override)
    }

    /// Binds a SQL `CREATE [OR REPLACE] TABLE` target against the current S3-CAS pointer.
    pub fn bind_write(
        &self,
        namespace: &[String],
        name: &str,
        location: &str,
        replace: bool,
    ) -> exn::Result<IcebergCatalogWrite, IoError> {
        let canonical = StorageLocation::parse_s3_warehouse(location)?;
        self.check_warehouse_child(&canonical)?;
        if self.view_exists(namespace, name)? {
            exn::bail!(IoError::cas_conflict("View already exists"))
        }
        let existing_entry = self.load_table_entry(namespace, name)?;
        if existing_entry.is_none() && self.discover(namespace, name)?.is_some() {
            exn::bail!(IoError::invalid_sql(
                "REGISTER TABLE before writing a discovered Iceberg table"
            ))
        }
        let base = match existing_entry {
            Some(CatalogTableEntry::Iceberg(loaded)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in Iceberg catalog",
                        namespace.join(".")
                    )));
                }
                let table_loc = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                if !canonical.matches(table_loc) {
                    exn::bail!(IoError::invalid_sql(
                        "CREATE OR REPLACE TABLE cannot change the location of a catalog table"
                    ));
                }
                Some((loaded.etag, loaded.pointer.metadata_location))
            }
            Some(CatalogTableEntry::Generic(loaded)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in catalog",
                        namespace.join(".")
                    )));
                }
                exn::bail!(IoError::invalid_sql(format!(
                    "Cannot replace existing '{}' table '{}.{name}' with Iceberg; run DROP TABLE first",
                    loaded.pointer.format,
                    namespace.join(".")
                )));
            }
            None => None,
        };
        Ok(IcebergCatalogWrite {
            kind: IcebergCatalogKind::S3Cas,
            warehouse: self.warehouse.to_string(),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            base,
        })
    }
}
