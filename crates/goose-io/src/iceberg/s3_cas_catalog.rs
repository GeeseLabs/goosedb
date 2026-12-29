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

//! Iceberg catalog pointers on local filesystems and S3, shared through `S3CasCatalog`.

mod commit;
mod store;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

pub(crate) use commit::ConflictOutcome;
pub(crate) use commit::S3CasCommit;
use commit::check_metadata_location;
pub(crate) use commit::goose_metadata;
pub(crate) use commit::pinned_write_metadata;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogError;
pub use goose_iceberg_catalog::CatalogMeta;
pub use goose_iceberg_catalog::CatalogTableEntry;
pub use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::DurabilityUncertain;
pub use goose_iceberg_catalog::GenericColumnSpec;
pub use goose_iceberg_catalog::GenericTablePointer;
pub use goose_iceberg_catalog::GenericTablePropertiesUpdate;
pub use goose_iceberg_catalog::LoadedGenericTable;
use goose_iceberg_catalog::LoadedView;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::s3_cas::CommittedTable;
use goose_iceberg_catalog::s3_cas::LoadedNamespace;
use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::NamespacePropertiesUpdate;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::TableMetadata;
use goose_ir::CasGenericCatalogBase;
use goose_ir::CasGenericCatalogWrite;
use goose_ir::ErrorCode;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;
pub use store::LocalFsCasStore;
use store::OpenDalCasStore;
#[cfg(feature = "test-utils")]
pub use store::WINDOWS_FS_RETRY_DELAYS_MS;
#[cfg(feature = "test-utils")]
pub use store::is_transient_windows_fs_error;
use store::json_str;
#[cfg(feature = "test-utils")]
pub use store::retry_windows_transient_op;

use super::metadata::IcebergTableMetadata;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::run_io;

/// Identifies a table inside an `iceberg` catalog for maintenance commits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3CasTableTarget {
    pub warehouse: String,
    pub namespace: Vec<String>,
    pub name: String,
}

/// Returns true when `uri` uses an S3-compatible scheme (`s3://`, `s3a://`, `s3n://`)
/// without query strings, fragments, or traversal segments.
pub fn is_s3_warehouse_uri(uri: &str) -> bool {
    let Some((scheme, rest)) = uri.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("s3")
        && !scheme.eq_ignore_ascii_case("s3a")
        && !scheme.eq_ignore_ascii_case("s3n")
    {
        return false;
    }
    if rest.is_empty()
        || rest.contains(['?', '#', '\0'])
        || rest.split('/').any(|seg| matches!(seg, "." | ".."))
    {
        return false;
    }
    let bucket = rest.split('/').next().unwrap_or_default();
    !bucket.is_empty()
}

pub(crate) fn canonical_s3_warehouse(uri: &str) -> exn::Result<String, IoError> {
    if !crate::is_remote_uri(uri) {
        let p = crate::LocalPathPolicy::resolve_path(&crate::local_path_from_location(uri)?)?;
        return super::metadata::path_to_file_uri(&p);
    }
    if !is_s3_warehouse_uri(uri) {
        exn::bail!(IoError::invalid_sql(
            "Iceberg catalog requires an s3:// warehouse URI"
        ));
    }
    Ok(crate::canonicalize_remote_uri(uri)?
        .trim_end_matches('/')
        .to_owned())
}

#[derive(Debug)]
struct IoErrBridge {
    code: ErrorCode,
    message: String,
}

impl fmt::Display for IoErrBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IoErrBridge {}

thread_local! {
    static LAST_IO_ERROR: RefCell<Option<(ErrorCode, String)>> = const { RefCell::new(None) };
}

struct ClearLastIoError;

impl ClearLastIoError {
    fn enter() -> Self {
        LAST_IO_ERROR.with(|slot| *slot.borrow_mut() = None);
        Self
    }
}

impl Drop for ClearLastIoError {
    fn drop(&mut self) {
        LAST_IO_ERROR.with(|slot| *slot.borrow_mut() = None);
    }
}

pub(super) fn io_to_anyhow(err: exn::Exn<IoError>) -> anyhow::Error {
    LAST_IO_ERROR.with(|slot| {
        *slot.borrow_mut() = Some((err.code, err.message.clone()));
    });
    anyhow::Error::new(IoErrBridge {
        code: err.code,
        message: err.message.clone(),
    })
}

fn map_cas_error(err: anyhow::Error) -> exn::Exn<IoError> {
    if err.is::<DurabilityUncertain>() {
        return IoError::commit_unknown(format!("{err:#}")).into();
    }
    if let Some(bridge) = err.downcast_ref::<IoErrBridge>() {
        return IoError::new(bridge.code, bridge.message.clone()).into();
    }
    if let Some(catalog) = err.downcast_ref::<CatalogError>() {
        return super::ownership::catalog_error(catalog).into();
    }
    if let Some(cas) = err.downcast_ref::<S3CasError>() {
        let io = match cas {
            S3CasError::Uncertain(_) => IoError::commit_unknown(cas.to_string()),
            S3CasError::Ownership(catalog) => super::ownership::catalog_error(catalog),
            S3CasError::CommitConflict { .. }
            | S3CasError::NamespaceConflict { .. }
            | S3CasError::TableAlreadyExists(_)
            | S3CasError::NamespaceAlreadyExists(_) => IoError::cas_conflict(cas.to_string()),
            S3CasError::NotFound(_)
            | S3CasError::TableNotFound(_)
            | S3CasError::NamespaceNotFound(_) => IoError::table_not_found(cas.to_string()),
            S3CasError::NamespaceNotEmpty(_) | S3CasError::InvalidIdentifier(_) => {
                IoError::invalid_sql(cas.to_string())
            }
            S3CasError::CorruptPointer { .. } => IoError::data_corruption(cas.to_string()),
            S3CasError::Operation(detail) => {
                let preserved = LAST_IO_ERROR.with(|slot| {
                    slot.borrow().as_ref().and_then(|(code, msg)| {
                        (!msg.is_empty() && detail.contains(msg.as_str())).then_some(*code)
                    })
                });
                match preserved {
                    Some(code) => IoError::new(code, detail.clone()),
                    None => IoError::internal(detail.clone()),
                }
            }
        };
        return io.into();
    }

    IoError::internal(format!("{err:#}")).into()
}

/// Thin `goose-io` adapter over `goose_iceberg_catalog::S3CasCatalog`.
#[derive(Clone)]
pub struct S3CasCatalogAdapter {
    warehouse: String,
    credentials: StorageCredentials,
    maintain_only: bool,
    inner: S3CasCatalog,
}

impl S3CasCatalogAdapter {
    fn verify_s3_cas_write_support(&self) -> exn::Result<(), IoError> {
        if !is_s3_warehouse_uri(&self.warehouse) {
            return Ok(());
        }
        let store = if self.maintain_only {
            OpenDalObjectStore::with_credentials_for_maintain(self.credentials.clone())
        } else {
            OpenDalObjectStore::with_credentials(self.credentials.clone())
        };
        let warehouse = self.warehouse.clone();
        run_io(async move { store.verify_s3_conditional_write_support(&warehouse).await })
    }
    fn with_cas_err<T>(
        &self,
        f: impl FnOnce(&S3CasCatalog) -> anyhow::Result<T>,
    ) -> exn::Result<T, IoError> {
        let _guard = ClearLastIoError::enter();
        f(&self.inner).map_err(map_cas_error)
    }

    fn with_table_err<T>(
        &self,
        ident: &TableIdent,
        is_load: bool,
        f: impl FnOnce(&S3CasCatalog) -> anyhow::Result<T>,
    ) -> exn::Result<T, IoError> {
        let _guard = ClearLastIoError::enter();
        f(&self.inner).map_err(|err| self.map_table_error(ident, err, is_load))
    }

    pub fn open(warehouse: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        Self::open_with_mode(warehouse, credentials, false)
    }

    /// Opens an S3-CAS / local-CAS catalog adapter whose conditional metadata updates authorize
    /// against [`crate::LocationPolicy::check_maintain_path`]. Reserved for Iceberg maintenance.
    pub(crate) fn open_for_maintain(
        warehouse: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_with_mode(warehouse, credentials, true)
    }

    fn open_with_mode(
        warehouse: &str,
        credentials: StorageCredentials,
        maintain_only: bool,
    ) -> exn::Result<Self, IoError> {
        let _guard = ClearLastIoError::enter();
        let warehouse = canonical_s3_warehouse(warehouse)?;
        credentials.location_policy().check_read_path(&warehouse)?;
        let store: Arc<dyn CasObjectStore> = if is_s3_warehouse_uri(&warehouse) {
            if maintain_only {
                Arc::new(OpenDalCasStore::new_for_maintain(
                    warehouse.clone(),
                    credentials.clone(),
                ))
            } else {
                Arc::new(OpenDalCasStore::new(warehouse.clone(), credentials.clone()))
            }
        } else if maintain_only {
            Arc::new(LocalFsCasStore::new_for_maintain(
                &warehouse,
                credentials.clone(),
            )?)
        } else {
            Arc::new(LocalFsCasStore::new(&warehouse, credentials.clone())?)
        };
        let inner = S3CasCatalog::new(&warehouse, store).map_err(map_cas_error)?;
        Ok(Self {
            warehouse,
            credentials,
            maintain_only,
            inner,
        })
    }

    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    pub fn default_location(
        warehouse: &str,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<String, IoError> {
        let _guard = ClearLastIoError::enter();
        let warehouse = canonical_s3_warehouse(warehouse)?;
        let ident = build_ident(namespace, name)?;
        let dummy = Arc::new(OpenDalCasStore::new(
            warehouse.clone(),
            StorageCredentials::default(),
        ));
        let cat = S3CasCatalog::new(&warehouse, dummy).map_err(map_cas_error)?;
        cat.default_table_location(&ident).map_err(map_cas_error)
    }

    /// The default location of a new table, or a sibling of it when another table still stores
    /// its files there. A rename leaves files in place, so the default location of the old name
    /// can stay in use.
    pub fn new_table_location(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<String, IoError> {
        let location = Self::default_location(&self.warehouse, namespace, name)?;
        let occupied = if crate::is_remote_uri(&location) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            let loc_check = location.clone();
            match run_io(async move { store.list_entries(&loc_check, false).await }) {
                Ok(entries) => !entries.is_empty(),
                Err(error) if error.code == ErrorCode::TableNotFound => false,
                Err(error) => return Err(error),
            }
        } else {
            crate::local_path_from_location(&location)?.exists()
        };
        if !occupied {
            return Ok(location);
        }
        // Files alone may be left over from DROP TABLE. Only a live table keeps its location.
        for ns in self.registered_namespaces()? {
            for table in self.list_tables(&ns)? {
                let Some(entry) = self.load_table_entry(&ns, &table)? else {
                    continue;
                };
                if let Ok(used) = entry.location()
                    && crate::same_storage_location(&used, &location)
                {
                    let suffix = super::writer::prepare::new_table_uuid();
                    return Ok(format!("{location}-{suffix}"));
                }
            }
        }
        Ok(location)
    }

    pub fn load_catalog_meta(&self) -> exn::Result<Option<CatalogMeta>, IoError> {
        self.with_cas_err(|inner| inner.load_catalog_meta())
    }

    pub fn ensure_catalog_meta(&self) -> exn::Result<CatalogMeta, IoError> {
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| inner.ensure_catalog_meta())
    }

    pub fn create_namespace(
        &self,
        namespace: &[String],
        properties: BTreeMap<String, String>,
    ) -> exn::Result<LoadedNamespace, IoError> {
        let ns = build_namespace(namespace)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| inner.create_namespace(&ns, properties))
    }

    /// Creates each missing prefix level in `namespace` idempotently.
    pub fn ensure_namespace_path(&self, namespace: &[String]) -> exn::Result<(), IoError> {
        if namespace.is_empty() {
            exn::bail!(IoError::invalid_sql("Iceberg namespace cannot be empty"));
        }
        self.verify_s3_cas_write_support()?;
        for depth in 1..=namespace.len() {
            let ns = build_namespace(&namespace[..depth])?;
            let _guard = ClearLastIoError::enter();
            match self.inner.create_namespace(&ns, BTreeMap::new()) {
                Ok(_) => {}
                Err(err)
                    if matches!(
                        err.downcast_ref::<S3CasError>(),
                        Some(S3CasError::NamespaceAlreadyExists(_))
                    ) => {}
                Err(err) => return Err(map_cas_error(err)),
            }
        }
        Ok(())
    }

    pub fn namespace_exists(&self, namespace: &[String]) -> exn::Result<bool, IoError> {
        let ns = build_namespace(namespace)?;
        self.with_cas_err(|inner| inner.namespace_exists(&ns))
    }

    pub fn load_namespace_properties(
        &self,
        namespace: &[String],
    ) -> exn::Result<BTreeMap<String, String>, IoError> {
        let ns = build_namespace(namespace)?;
        self.with_cas_err(|inner| inner.load_namespace_properties(&ns))
    }

    pub fn update_namespace_properties(
        &self,
        namespace: &[String],
        updates: BTreeMap<String, String>,
        removals: &[String],
    ) -> exn::Result<NamespacePropertiesUpdate, IoError> {
        let ns = build_namespace(namespace)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| inner.update_namespace_properties(&ns, updates, removals))
    }

    pub fn list_namespaces(
        &self,
        parent: Option<&[String]>,
    ) -> exn::Result<Vec<Vec<String>>, IoError> {
        let parent_ns = parent.map(build_namespace).transpose()?;
        let found = self.with_cas_err(|inner| inner.list_namespaces(parent_ns.as_ref()))?;
        Ok(found.into_iter().map(|n| n.levels().to_vec()).collect())
    }

    /// Lists all namespaces recursively (depth-first) across the warehouse.
    pub fn list_all_namespaces(&self) -> exn::Result<Vec<Vec<String>>, IoError> {
        let mut out = self.registered_namespaces()?;
        for (ns, _) in self.local_tables()? {
            out.insert(ns);
        }
        Ok(out.into_iter().collect())
    }

    fn registered_namespaces(&self) -> exn::Result<BTreeSet<Vec<String>>, IoError> {
        let mut out = BTreeSet::new();
        let mut stack = self.with_cas_err(|inner| inner.list_namespaces(None))?;
        while let Some(ns) = stack.pop() {
            let children = self.with_cas_err(|inner| inner.list_namespaces(Some(&ns)))?;
            out.insert(ns.levels().to_vec());
            stack.extend(children);
        }
        Ok(out
            .into_iter()
            .filter(|ns| !ns[0].starts_with(['.', '_']))
            .collect())
    }

    fn local_tables(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut out = Vec::new();
        if crate::is_remote_uri(&self.warehouse) {
            return Ok(out);
        }
        let root = crate::local_path_from_location(&self.warehouse)?;
        if !root.is_dir() {
            return Ok(out);
        }
        let dirs = |p: &std::path::Path| -> exn::Result<Vec<String>, IoError> {
            let mut names = Vec::new();
            for e in std::fs::read_dir(p).map_err(|e| crate::local_access_error(p, e))? {
                let e = e.map_err(|e| crate::local_access_error(p, e))?;
                if e.file_type()
                    .map_err(|e| crate::local_access_error(p, e))?
                    .is_dir()
                    && let Ok(n) = e.file_name().into_string()
                    && !n.starts_with(['.', '_'])
                {
                    names.push(n)
                }
            }
            Ok(names)
        };
        for n in dirs(&root)? {
            let ns = vec![n];
            for t in dirs(&root.join(&ns[0]))? {
                if !self.table_exists(&ns, &t)?
                    && !self.view_exists(&ns, &t)?
                    && self.discover(&ns, &t)?.is_some()
                {
                    out.push((ns.clone(), t))
                }
            }
        }
        Ok(out)
    }

    /// Local tables found in the directory of `namespace` that the catalog does not track.
    pub fn unregistered_tables(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        Ok(self
            .local_tables()?
            .into_iter()
            .filter(|(ns, _)| ns == namespace)
            .map(|(_, name)| name)
            .collect())
    }

    pub fn drop_namespace(&self, namespace: &[String]) -> exn::Result<(), IoError> {
        let ns = build_namespace(namespace)?;
        self.with_cas_err(|inner| inner.drop_namespace(&ns))
    }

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
            &super::ownership::write_origin(origin),
        )
        .map_err(|err| super::ownership::catalog_error(&err))?;
        self.with_cas_err(|inner| inner.create_table(&ident, metadata))
    }

    /// Computes the deterministic catalog-encoded `<ns>/<name>` path without the per-table UUID
    /// suffix that `S3CasCatalog::default_table_location` appends for fresh table roots.
    fn encoded_table_relative_path(&self, ident: &TableIdent) -> exn::Result<String, IoError> {
        let default_loc = self.with_cas_err(|inner| inner.default_table_location(ident))?;
        let relative = default_loc
            .strip_prefix(&self.warehouse)
            .and_then(|p| p.strip_prefix('/'))
            .ok_or_else(|| IoError::access_denied("Invalid table location"))?;
        Ok(strip_uuid_v4_suffix(relative).to_owned())
    }

    fn table_metadata_location(&self, ident: &TableIdent) -> Option<String> {
        let relative = self.encoded_table_relative_path(ident).ok()?;
        let pointer_path = format!("{}/_catalog/tables/{relative}.json", self.warehouse);
        let obj = self.inner.store().get_with_etag(&pointer_path).ok()??;
        json_str(&obj.bytes, "metadata_location")
    }

    fn map_table_error(
        &self,
        ident: &TableIdent,
        err: anyhow::Error,
        is_load: bool,
    ) -> exn::Exn<IoError> {
        if err.is::<DurabilityUncertain>()
            || err.downcast_ref::<IoErrBridge>().is_some()
            || err.downcast_ref::<CatalogError>().is_some()
            || err.downcast_ref::<S3CasError>().is_some()
        {
            return map_cas_error(err);
        }
        let mut io_not_found = false;
        let mut has_other_io = false;
        let mut has_json_err = false;
        for cause in err.chain() {
            if cause.is::<serde_json::Error>() {
                has_json_err = true;
            }
            if let Some(io_err) = cause.downcast_ref::<std::io::Error>() {
                if io_err.kind() == std::io::ErrorKind::NotFound {
                    io_not_found = true;
                } else {
                    has_other_io = true;
                }
            }
        }
        if has_other_io || (!is_load && !has_json_err) {
            return map_cas_error(err);
        }
        if let Some(meta_loc) = self.table_metadata_location(ident) {
            let detail = format!("{err:#}");
            let label = crate::redact_uri(&meta_loc);
            let local_path = crate::local_path_from_location(&meta_loc)
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
            let already_has_path = detail.contains(&meta_loc)
                || detail.contains(&label)
                || local_path.as_deref().is_some_and(|p| {
                    // File URIs use forward slashes, but the local store reports
                    // the canonical Windows path with native separators.
                    detail.contains(p) || (cfg!(windows) && detail.contains(&p.replace('/', "\\")))
                });
            let prefix = if has_json_err {
                "Failed to parse Iceberg TableMetadata"
            } else if io_not_found {
                "Missing Iceberg TableMetadata"
            } else {
                "Failed to load Iceberg TableMetadata"
            };
            let msg = if already_has_path {
                format!("{prefix}: {detail}")
            } else {
                format!("{prefix} {label}: {detail}")
            };
            return IoError::data_corruption(msg).into();
        }
        map_cas_error(err)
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
        let _guard = ClearLastIoError::enter();
        match self.inner.load_table_pointer(&ident) {
            Ok(found) => Ok(Some(found)),
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                Ok(None)
            }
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
        let _guard = ClearLastIoError::enter();
        match self.inner.load_table_entry(&ident) {
            Ok(entry) => Ok(Some(entry)),
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(self.map_table_error(&ident, err, true)),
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

    /// Discover a legacy local table for reads only. A pointer lock survives
    /// a drop or rename and prevents its old data from being rediscovered.
    pub fn discover(&self, ns: &[String], name: &str) -> exn::Result<Option<String>, IoError> {
        if crate::is_remote_uri(&self.warehouse)
            || ns.len() != 1
            || ns[0].starts_with(['.', '_'])
            || name.starts_with(['.', '_'])
        {
            return Ok(None);
        }
        let ident = build_ident(ns, name)?;
        let relative = self.encoded_table_relative_path(&ident)?;
        let location = format!("{}/{relative}", self.warehouse);
        let root = crate::local_path_from_location(&self.warehouse)?;
        let dir = crate::local_path_from_location(&location)?.join("metadata");
        let (ns_key, table_key) = relative
            .split_once('/')
            .ok_or_else(|| IoError::invalid_sql("Missing namespace"))?;
        if !dir.is_dir()
            || root
                .join("_catalog/tables")
                .join(ns_key)
                .join(format!(".{table_key}.json.lock"))
                .exists()
        {
            return Ok(None);
        }
        self.credentials
            .location_policy()
            .check_read_path(&location)?;
        let resolved = crate::LocalPathPolicy::resolve_path(&dir)?;
        if resolved != dir || !resolved.starts_with(root) {
            exn::bail!(IoError::access_denied("Table outside warehouse"))
        }
        if let Some((_, path)) = super::metadata::discover_local_metadata(&dir)? {
            if path.is_symlink()
                || !path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with('v') && n.ends_with(".metadata.json"))
            {
                return Ok(None);
            }
            return super::metadata::path_to_file_uri(&path).map(Some);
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
        self.with_table_err(&ident, false, |inner| {
            inner.commit_table_with_origin(
                &ident,
                expected_etag,
                next,
                &super::ownership::write_origin(origin),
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
            .with_write_origin(super::ownership::write_origin(origin))
            .with_strict_history_validation(strict_history_validation);
        self.with_table_err(&ident, false, |inner| {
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
        let mut local_purge_dir = None;
        if purge
            && !crate::is_remote_uri(&self.warehouse)
            && let Some(loaded) = self.load_table(namespace, name)?
            && let Some(loc) = loaded
                .metadata
                .json()
                .get("location")
                .and_then(|v| v.as_str())
            && self.check_warehouse_child(loc).is_ok()
            && let Ok(path) = crate::local_path_from_location(loc)
            && path.is_dir()
        {
            local_purge_dir = Some(path);
        }
        self.with_table_err(&ident, false, |inner| {
            inner.drop_table_with_origin(&ident, purge, &super::ownership::write_origin(origin))
        })?;
        if purge {
            self.cleanup_purged_local_artifacts(&ident, local_purge_dir.as_deref());
        }
        Ok(())
    }

    fn cleanup_purged_local_artifacts(
        &self,
        ident: &TableIdent,
        table_dir: Option<&std::path::Path>,
    ) {
        if crate::is_remote_uri(&self.warehouse) {
            return;
        }
        if let Some(dir) = table_dir {
            cleanup_local_table_dir_and_locks(dir);
        }
        if let Ok(root) = crate::local_path_from_location(&self.warehouse)
            && let Ok(relative) = self.encoded_table_relative_path(ident)
        {
            let pointer_path = root
                .join("_catalog")
                .join("tables")
                .join(format!("{relative}.json"));
            store::cleanup_local_pointer_lock(&pointer_path);
        }
    }

    pub fn rename_table(
        &self,
        from_namespace: &[String],
        from_name: &str,
        to_namespace: &[String],
        to_name: &str,
    ) -> exn::Result<LoadedTable, IoError> {
        let from = build_ident(from_namespace, from_name)?;
        let to = build_ident(to_namespace, to_name)?;
        self.with_table_err(&from, false, |inner| inner.rename_table(&from, &to))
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
        self.with_table_err(&from, false, |inner| {
            inner.rename_table_with_origin(&from, &to, &super::ownership::write_origin(origin))
        })
    }

    /// Creates a view as an ad-hoc writer. A table or view with the same name fails as already
    /// existing; declaring `goose.managed_by` requires [`Self::create_view_with_origin`] with a
    /// matching managed origin or override.
    pub fn create_view(
        &self,
        namespace: &[String],
        name: &str,
        request: CreateViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        self.create_view_with_origin(namespace, name, request, &WriteOriginWire::Adhoc)
    }

    /// Creates a view as `origin`, enforcing `goose.managed_by` ownership on the initial view
    /// properties so ad-hoc writers cannot squat managed view ownership.
    pub fn create_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        request: CreateViewRequest,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        goose_iceberg_catalog::check_managed_write(
            &ident.to_string(),
            &request.properties,
            &super::ownership::write_origin(origin),
        )
        .map_err(|err| super::ownership::catalog_error(&err))?;
        self.with_cas_err(|inner| inner.create_view(&ident, request))
    }

    /// Loads a view with its ETag, or `None` when no view has this name.
    pub fn load_view(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedView>, IoError> {
        let ident = build_ident(namespace, name)?;
        let _guard = ClearLastIoError::enter();
        match self.inner.load_view(&ident) {
            Ok(loaded) => {
                self.inner.resolve_object(&ident).map_err(map_cas_error)?;
                Ok(Some(loaded))
            }
            Err(err)
                if matches!(
                    err.downcast_ref::<CatalogError>(),
                    Some(CatalogError::NotFound(_))
                ) =>
            {
                Ok(None)
            }
            Err(err) => Err(map_cas_error(err)),
        }
    }

    /// Appends a new view version. An `expected_etag` that no longer matches is a conflict.
    pub fn replace_view(
        &self,
        namespace: &[String],
        name: &str,
        request: ReplaceViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        self.replace_view_with_origin(namespace, name, request, &WriteOriginWire::Adhoc)
    }

    pub fn replace_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        request: ReplaceViewRequest,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        let write_origin = super::ownership::write_origin(origin);
        if let Some(props) = &request.properties {
            goose_iceberg_catalog::check_managed_write(&ident.to_string(), props, &write_origin)
                .map_err(|err| super::ownership::catalog_error(&err))?;
        }
        self.with_cas_err(|inner| inner.replace_view_with_origin(&ident, request, &write_origin))
    }

    pub fn drop_view(&self, namespace: &[String], name: &str) -> exn::Result<(), IoError> {
        self.drop_view_with_origin(namespace, name, &WriteOriginWire::Adhoc)
    }

    pub fn drop_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        self.with_cas_err(|inner| {
            inner.drop_view_with_origin(&ident, &super::ownership::write_origin(origin))
        })
    }

    pub fn drop_view_if_match_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        tag: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.drop_view_if_match_with_origin(
                &ident,
                tag,
                &super::ownership::write_origin(origin),
            )
        })
    }

    pub fn view_exists(&self, namespace: &[String], name: &str) -> exn::Result<bool, IoError> {
        let ident = build_ident(namespace, name)?;
        self.with_cas_err(|inner| inner.view_exists(&ident))
    }

    pub fn list_views(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let ns = build_namespace(namespace)?;
        if !self.namespace_exists(namespace)? {
            return Ok(Vec::new());
        }
        let views = self.with_cas_err(|inner| inner.list_views(&ns))?;
        Ok(views.into_iter().map(|v| v.name).collect())
    }

    /// Lists `(namespace_levels, view_name)` across all namespaces in the warehouse.
    pub fn list_all_views(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut out = Vec::new();
        for ns in self.registered_namespaces()? {
            for view in self.list_views(&ns)? {
                out.push((ns.clone(), view));
            }
        }
        Ok(out)
    }

    /// Registers an existing Iceberg table at `location` (table root or `.metadata.json`)
    /// into this catalog using atomic `If-None-Match: *` pointer creation.
    pub fn register_table(
        &self,
        namespace: &[String],
        name: &str,
        location: &str,
    ) -> exn::Result<CommittedTable, IoError> {
        let canonical = canonical_s3_warehouse(location)?;
        self.check_warehouse_child(&canonical)?;
        let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
        let meta_path = if canonical.ends_with(".json") {
            canonical
        } else {
            super::metadata::find_latest_metadata_location_in_store(&store, &canonical)?
                .map(|(_, path, _)| path)
                .ok_or_else(|| IoError::table_not_found("No Iceberg metadata in table directory"))?
        };
        let key = meta_path.clone();
        let bytes = run_io(async move { store.read_all(&key).await })?;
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
        let root = canonical_s3_warehouse(loc)?;
        self.check_warehouse_child(&root)?;
        check_metadata_location(&root, &canonical_s3_warehouse(&meta_path)?)?;
        // Local imports must not give an existing data directory a second owner.
        // The pointer CAS below still decides races for the same identifier.
        if !crate::is_remote_uri(&root) {
            let path = crate::local_path_from_location(&root)?;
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
        let canonical = canonical_s3_warehouse(location)?;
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
                    .map(|s| s.trim_end_matches('/'))
                    .unwrap_or_default();
                if table_loc != canonical {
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
            warehouse: self.warehouse.clone(),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            base,
        })
    }

    pub fn create_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        pointer: &GenericTablePointer,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.create_generic_table_with_origin(
                &ident,
                pointer,
                &crate::governance::write_origin(origin),
            )
        })
    }

    pub fn replace_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: &str,
        next: &GenericTablePointer,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.replace_generic_table_with_origin(
                &ident,
                expected_etag,
                next,
                &crate::governance::write_origin(origin),
            )
        })
    }

    pub fn update_generic_table_properties_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
        origin: &WriteOriginWire,
    ) -> exn::Result<GenericTablePropertiesUpdate, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.update_generic_table_properties_with_origin(
                &ident,
                expected_etag,
                updates,
                removals,
                &crate::governance::write_origin(origin),
            )
        })
    }

    pub fn rename_generic_table_with_origin(
        &self,
        from_namespace: &[String],
        from_name: &str,
        to_namespace: &[String],
        to_name: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let from = build_ident(from_namespace, from_name)?;
        let to = build_ident(to_namespace, to_name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.rename_generic_table_with_origin(
                &from,
                &to,
                &crate::governance::write_origin(origin),
            )
        })
    }

    pub fn drop_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        let mut local_purge_dir = None;
        if purge && let Some(loaded) = self.load_generic_table(namespace, name)? {
            crate::governance::check_managed_write(
                &ident.to_string(),
                &loaded.pointer.properties,
                origin,
            )?;
            if self
                .check_warehouse_child(&loaded.pointer.location)
                .is_err()
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "DROP TABLE '{ident}' PURGE is not supported for external table locations outside the catalog warehouse"
                )));
            }
            if !crate::is_remote_uri(&loaded.pointer.location)
                && let Ok(path) = crate::local_path_from_location(&loaded.pointer.location)
                && path.is_dir()
            {
                local_purge_dir = Some(path);
            }
        }
        self.with_cas_err(|inner| {
            inner.drop_generic_table_with_origin(
                &ident,
                purge,
                &crate::governance::write_origin(origin),
            )
        })?;
        if purge {
            self.cleanup_purged_local_artifacts(&ident, local_purge_dir.as_deref());
        }
        Ok(())
    }
}

/// Parameters for [`S3CasCatalogAdapter::register_generic_table`].
pub struct GenericTableRegistration<'a> {
    pub format: &'a str,
    pub location: &'a str,
    pub credentials: StorageCredentials,
    pub origin: &'a WriteOriginWire,
}

impl S3CasCatalogAdapter {
    /// Registers an existing non-Iceberg dataset (`parquet`, `goose`, `csv`, `jsonl`, etc.) at
    /// `reg.location` into `_catalog/tables/<ns>/<table>.json` after verifying it is readable.
    pub fn register_generic_table(
        &self,
        namespace: &[String],
        name: &str,
        reg: GenericTableRegistration<'_>,
        registry: &crate::FormatRegistry,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let ident = build_ident(namespace, name)?;
        let canonical = canonical_generic_table_location(reg.location)?;
        self.check_not_catalog_metadata(&canonical)?;
        let normalized_format = reg.format.trim().to_ascii_lowercase();
        let effective_credentials =
            if reg.credentials.is_empty() && self.check_warehouse_child(&canonical).is_ok() {
                self.credentials.clone()
            } else {
                reg.credentials
            };
        let source = crate::open_with_format(
            name,
            &canonical,
            &normalized_format,
            &BTreeMap::new(),
            effective_credentials,
            registry,
        )?;
        let discovered_partitions = crate::source_partition_columns(source.as_ref());
        if let Some(existing) = self.load_generic_table(namespace, name)?
            && existing.pointer.format == normalized_format
            && existing.pointer.location == canonical
        {
            crate::governance::check_managed_write(
                &ident.to_string(),
                &existing.pointer.properties,
                reg.origin,
            )?;
            return Ok(existing);
        }
        let mut properties = crate::governance::build_created_table_properties(
            &ident.to_string(),
            &BTreeMap::new(),
            reg.origin,
        )?;
        if let Some(encoded) =
            crate::dataset_layout::encode_cas_partition_columns(&discovered_partitions)
        {
            properties.insert(
                crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                encoded,
            );
        }
        self.ensure_namespace_path(namespace)?;
        let pointer =
            GenericTablePointer::with_generated_uuid(normalized_format, canonical, properties)
                .map_err(map_cas_error)?;
        self.create_generic_table_with_origin(namespace, name, &pointer, reg.origin)
    }
}

impl S3CasCatalogAdapter {
    /// Binds a non-Iceberg `CREATE [OR REPLACE] TABLE` target against `_catalog/tables/`.
    pub fn bind_generic_write(
        &self,
        namespace: &[String],
        name: &str,
        location: &str,
        format: &str,
        replace: bool,
    ) -> exn::Result<CasGenericCatalogWrite, IoError> {
        let _ = build_ident(namespace, name)?;
        let canonical = canonical_generic_table_location(location)?;
        self.check_warehouse_child(&canonical)?;
        if self.view_exists(namespace, name)? {
            exn::bail!(IoError::cas_conflict("View already exists"));
        }
        let existing = self.load_table_entry(namespace, name)?;
        if existing.is_none() && self.discover(namespace, name)?.is_some() {
            exn::bail!(IoError::invalid_sql(
                "REGISTER TABLE before writing a discovered Iceberg table"
            ));
        }
        let base = match existing {
            Some(CatalogTableEntry::Generic(loaded)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in catalog",
                        namespace.join(".")
                    )));
                }
                if loaded.pointer.format == format && loaded.pointer.location != canonical {
                    exn::bail!(IoError::invalid_sql(
                        "CREATE OR REPLACE TABLE cannot change the location of a catalog table"
                    ));
                }
                Some(CasGenericCatalogBase {
                    etag: loaded.etag,
                    table_uuid: loaded.pointer.table_uuid,
                    format: loaded.pointer.format,
                    properties: loaded.pointer.properties,
                })
            }
            Some(CatalogTableEntry::Iceberg(_)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in catalog",
                        namespace.join(".")
                    )));
                }
                exn::bail!(IoError::invalid_sql(format!(
                    "Cannot replace existing Iceberg table '{}.{name}' with format '{format}'; run DROP TABLE first",
                    namespace.join(".")
                )));
            }
            None => None,
        };
        Ok(CasGenericCatalogWrite {
            warehouse: self.warehouse.clone(),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            base,
            is_dml_write: false,
        })
    }

    /// Validates `goose.managed_by` ownership and catalog revision before a generic CAS sink
    /// writes any data files.
    pub fn preflight_generic_sink(
        &self,
        bound: &CasGenericCatalogWrite,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(&bound.namespace, &bound.name)?;
        let label = ident.to_string();
        let current = self.load_table_entry(&bound.namespace, &bound.name)?;
        if bound.is_dml_write {
            let Some(CatalogTableEntry::Generic(loaded)) = current else {
                exn::bail!(IoError::cas_conflict(format!(
                    "Catalog table '{label}' was dropped or replaced during write"
                )));
            };
            if let Some(base) = &bound.base
                && loaded.pointer.table_uuid != base.table_uuid
            {
                exn::bail!(IoError::cas_conflict(format!(
                    "Catalog table '{label}' was replaced during write"
                )));
            }
            crate::governance::check_managed_write(&label, &loaded.pointer.properties, origin)?;
            return Ok(());
        }
        match (&bound.base, current) {
            (None, None) => {
                let _ = crate::governance::build_created_table_properties(
                    &label,
                    table_properties,
                    origin,
                )?;
                Ok(())
            }
            (None, Some(_)) => Err(IoError::cas_conflict(format!(
                "Table '{label}' already exists in catalog"
            ))
            .into()),
            (Some(base), Some(CatalogTableEntry::Generic(loaded))) => {
                if loaded.etag != base.etag {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Catalog table '{label}' changed since binding"
                    )));
                }
                let _ = crate::governance::build_replaced_table_properties(
                    &label,
                    &loaded.pointer.properties,
                    table_properties,
                    origin,
                )?;
                Ok(())
            }
            (Some(_), _) => Err(IoError::cas_conflict(format!(
                "Catalog table '{label}' changed since binding"
            ))
            .into()),
        }
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer
    /// after dataset files have been committed.
    pub fn publish_generic_sink(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.publish_generic_sink_with_schema(
            bound,
            format,
            location,
            None,
            table_properties,
            origin,
        )
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer,
    /// persisting declared column types on non-self-describing text formats (`jsonl`, `csv`,
    /// `tsv`).
    pub fn publish_generic_sink_with_schema(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.publish_generic_sink_with_layout(
            bound,
            format,
            location,
            schema,
            &[],
            table_properties,
            origin,
        )
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer,
    /// persisting declared column types on non-self-describing text formats (`jsonl`, `csv`,
    /// `tsv`) and declared partition column metadata for partitioned generic tables.
    #[expect(
        clippy::too_many_arguments,
        reason = "Generic CAS sink publication mirrors catalog target, format, location, schema, partition layout, properties, and write origin."
    )]
    pub fn publish_generic_sink_with_layout(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        partition_by: &[String],
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(&bound.namespace, &bound.name)?;
        let label = ident.to_string();
        if bound.is_dml_write {
            return self.preflight_generic_sink(bound, table_properties, origin);
        }
        let canonical = canonical_generic_table_location(location)?;
        self.check_warehouse_child(&canonical)?;
        let declared_cols = schema.and_then(|s| schema_to_generic_column_specs(format, s));
        match &bound.base {
            None => {
                let mut props = crate::governance::build_created_table_properties(
                    &label,
                    table_properties,
                    origin,
                )?;
                if let Some(encoded) =
                    crate::dataset_layout::encode_cas_partition_columns(partition_by)
                {
                    props.insert(
                        crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                        encoded,
                    );
                } else {
                    props.remove(crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY);
                }
                self.ensure_namespace_path(&bound.namespace)?;
                let mut pointer =
                    GenericTablePointer::with_generated_uuid(format, canonical, props)
                        .map_err(map_cas_error)?;
                if let Some(cols) = declared_cols {
                    pointer = pointer.with_schema(cols);
                }
                self.create_generic_table_with_origin(
                    &bound.namespace,
                    &bound.name,
                    &pointer,
                    origin,
                )
                .map(drop)
            }
            Some(base) => {
                let mut next_props = crate::governance::build_replaced_table_properties(
                    &label,
                    &base.properties,
                    table_properties,
                    origin,
                )?;
                if let Some(encoded) =
                    crate::dataset_layout::encode_cas_partition_columns(partition_by)
                {
                    next_props.insert(
                        crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                        encoded,
                    );
                } else {
                    next_props.remove(crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY);
                }
                let mut pointer =
                    GenericTablePointer::new(format, &base.table_uuid, canonical, next_props)
                        .map_err(map_cas_error)?;
                if let Some(cols) = declared_cols {
                    pointer = pointer.with_schema(cols);
                }
                self.replace_generic_table_with_origin(
                    &bound.namespace,
                    &bound.name,
                    &base.etag,
                    &pointer,
                    origin,
                )
                .map(drop)
            }
        }
    }

    fn check_not_catalog_metadata(&self, location: &str) -> exn::Result<(), IoError> {
        let catalog_root = format!("{}/_catalog", self.warehouse);
        if location == self.warehouse
            || location == catalog_root
            || location.starts_with(&format!("{catalog_root}/"))
            || catalog_root.starts_with(&format!("{location}/"))
        {
            exn::bail!(IoError::access_denied(
                "Table location cannot overlap the warehouse root or _catalog metadata directory"
            ));
        }
        Ok(())
    }

    pub(crate) fn check_warehouse_child(&self, location: &str) -> exn::Result<(), IoError> {
        let prefix = format!("{}/", self.warehouse);
        if !location.starts_with(&prefix) || location.starts_with(&format!("{prefix}_catalog")) {
            exn::bail!(IoError::access_denied(
                "Iceberg table location must reside inside the mounted warehouse"
            ));
        }
        Ok(())
    }

    pub(crate) fn load_goose_metadata(
        &self,
        metadata_location: &str,
    ) -> exn::Result<IcebergTableMetadata, IoError> {
        let store: Arc<dyn crate::ObjectStore> = Arc::new(OpenDalObjectStore::with_credentials(
            self.credentials.clone(),
        ));
        IcebergTableMetadata::load_from_store(&store, metadata_location)
    }
}

fn cleanup_local_table_dir_and_locks(dir: &std::path::Path) {
    if dir.is_dir() {
        let _ = std::fs::remove_dir_all(dir);
    }
    if let (Some(parent), Some(name)) = (dir.parent(), dir.file_name().and_then(|n| n.to_str())) {
        for candidate in [
            parent.join(format!(".{name}.lock")),
            parent.join(format!(".goose-lock-{name}")),
        ] {
            if !candidate.is_symlink() {
                let _ = std::fs::remove_file(candidate);
            }
        }
    }
}

pub(crate) fn canonical_generic_table_location(uri: &str) -> exn::Result<String, IoError> {
    if !crate::is_remote_uri(uri) {
        let p = crate::LocalPathPolicy::resolve_path(&crate::local_path_from_location(uri)?)?;
        return super::metadata::path_to_file_uri(&p);
    }
    Ok(crate::canonicalize_remote_uri(uri)?
        .trim_end_matches('/')
        .to_owned())
}

fn strip_uuid_v4_suffix(path: &str) -> &str {
    // `S3CasCatalog::default_table_location` appends `-<uuid-v4>` (37 ASCII bytes).
    let Some(split) = path.len().checked_sub(37) else {
        return path;
    };
    let Some((prefix, suffix)) = path.split_at_checked(split) else {
        return path;
    };
    if !suffix.starts_with('-') {
        return path;
    }
    let uuid = &suffix[1..];
    let is_uuid = uuid.split('-').map(str::len).eq([8, 4, 4, 4, 12])
        && uuid.bytes().all(|b| b == b'-' || b.is_ascii_hexdigit());
    if is_uuid { prefix } else { path }
}

fn schema_to_generic_column_specs(
    format: &str,
    schema: &goose_ir::Schema,
) -> Option<Vec<GenericColumnSpec>> {
    let normalized = format.trim().to_ascii_lowercase();
    if !matches!(
        normalized.as_str(),
        "jsonl" | "ndjson" | "json" | "csv" | "tsv"
    ) {
        return None;
    }
    Some(
        schema
            .fields()
            .iter()
            .map(|field| GenericColumnSpec {
                name: field.name.clone(),
                data_type: field.data_type.sql_name(),
                nullable: field.nullable,
            })
            .collect(),
    )
}

fn build_namespace(levels: &[String]) -> exn::Result<Namespace, IoError> {
    Namespace::new(levels.iter().cloned()).map_err(map_cas_error)
}

fn build_ident(namespace: &[String], name: &str) -> exn::Result<TableIdent, IoError> {
    let ns = build_namespace(namespace)?;
    TableIdent::new(ns, name).map_err(map_cas_error)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn map_cas_error_for_test(err: anyhow::Error) -> exn::Exn<IoError> {
    map_cas_error(err)
}
