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
mod generic;
mod local;
mod store;
mod tables;
mod views_and_registration;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) use commit::S3CasCommit;
pub(crate) use commit::goose_metadata;
pub(crate) use commit::pinned_write_metadata;
pub use generic::CAS_MANAGED_LOCATION_PROPERTY;
pub(crate) use generic::pointer_has_managed_location;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogError;
pub use goose_iceberg_catalog::CatalogMeta;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::CatalogStoreErrorKind;
pub use goose_iceberg_catalog::CatalogTableEntry;
pub use goose_iceberg_catalog::CatalogTablePointer;
pub use goose_iceberg_catalog::GenericColumnSpec;
pub use goose_iceberg_catalog::GenericTablePointer;
pub use goose_iceberg_catalog::GenericTablePropertiesUpdate;
pub use goose_iceberg_catalog::LoadedGenericTable;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::s3_cas::LoadedNamespace;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::NamespacePropertiesUpdate;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_ir::ErrorCode;
pub use store::LocalFsCasStore;
use store::OpenDalCasStore;
use store::PointerWriteTracker;
#[cfg(feature = "test-utils")]
pub use store::WINDOWS_FS_RETRY_DELAYS_MS;
#[cfg(feature = "test-utils")]
pub use store::is_transient_windows_fs_error;
#[cfg(feature = "test-utils")]
pub use store::retry_windows_transient_op;
pub use views_and_registration::GenericTableRegistration;

use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::location::StorageLocation;
use crate::object_store::run_io_for_host;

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

/// Thin `goose-io` adapter over `goose_iceberg_catalog::S3CasCatalog`.
#[derive(Clone)]
pub struct S3CasCatalogAdapter {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) lh: Arc<crate::LakehouseGlobalContext>,
    pub(crate) warehouse: StorageLocation,
    pub(crate) credentials: StorageCredentials,
    maintain_only: bool,
    pointer_writes: PointerWriteTracker,
    pub(crate) inner: S3CasCatalog,
}

impl S3CasCatalogAdapter {
    pub(crate) fn verify_s3_cas_write_support(&self) -> exn::Result<(), IoError> {
        if !self.warehouse.is_remote() {
            return Ok(());
        }
        let store = if self.maintain_only {
            OpenDalObjectStore::with_credentials_for_maintain_for_host(
                Arc::clone(&self.host),
                self.credentials.clone(),
            )
        } else {
            OpenDalObjectStore::with_credentials_for_host(
                Arc::clone(&self.host),
                self.credentials.clone(),
            )
        };
        let warehouse = self.warehouse.to_string();
        run_io_for_host(&self.host, &self.io, async move {
            store.verify_s3_conditional_write_support(&warehouse).await
        })
    }

    pub(crate) fn with_cas_err<T>(
        &self,
        f: impl FnOnce(&S3CasCatalog) -> goose_iceberg_catalog::Result<T>,
    ) -> exn::Result<T, IoError> {
        f(&self.inner).map_err(map_cas_error)
    }

    pub fn open(warehouse: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_for_host(host, io, warehouse, credentials)
    }

    pub fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        warehouse: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_with_mode(host, io, warehouse, credentials, false)
    }

    pub fn open_for_global(
        host: &Arc<goose_ir::GlobalContext>,
        warehouse: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let io = crate::IoGlobalContext::of(host);
        Self::open_for_host(Arc::clone(host), io, warehouse, credentials)
    }

    /// Opens an S3-CAS / local-CAS catalog adapter whose conditional metadata updates authorize
    /// against [`crate::LocationPolicy::check_maintain_path`]. Reserved for Iceberg maintenance.
    pub(crate) fn open_for_maintain(
        warehouse: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::open_for_maintain_for_host(host, io, warehouse, credentials)
    }

    pub(crate) fn open_for_maintain_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        warehouse: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_with_mode(host, io, warehouse, credentials, true)
    }

    fn open_with_mode(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        warehouse: &str,
        credentials: StorageCredentials,
        maintain_only: bool,
    ) -> exn::Result<Self, IoError> {
        let location = StorageLocation::parse_s3_warehouse(warehouse)?;
        let warehouse = location.to_string();
        credentials.location_policy().check_read_path(&warehouse)?;
        let pointer_writes = PointerWriteTracker::default();
        let store: Arc<dyn CasObjectStore> = if location.is_remote() {
            if maintain_only {
                Arc::new(OpenDalCasStore::new_for_maintain_for_host(
                    Arc::clone(&host),
                    Arc::clone(&io),
                    warehouse.clone(),
                    credentials.clone(),
                    pointer_writes.clone(),
                ))
            } else {
                Arc::new(OpenDalCasStore::new_for_host(
                    Arc::clone(&host),
                    Arc::clone(&io),
                    warehouse.clone(),
                    credentials.clone(),
                    pointer_writes.clone(),
                ))
            }
        } else if maintain_only {
            Arc::new(LocalFsCasStore::new_for_maintain_with_tracker_for_host(
                Arc::clone(&host),
                Arc::clone(&io),
                &warehouse,
                credentials.clone(),
                pointer_writes.clone(),
            )?)
        } else {
            Arc::new(LocalFsCasStore::new_with_tracker_for_host(
                Arc::clone(&host),
                Arc::clone(&io),
                &warehouse,
                credentials.clone(),
                pointer_writes.clone(),
            )?)
        };
        let lh = crate::LakehouseGlobalContext::of(&host);
        let inner = S3CasCatalog::new(&warehouse, store).map_err(map_cas_error)?;
        Ok(Self {
            host,
            io,
            lh,
            warehouse: location,
            credentials,
            maintain_only,
            pointer_writes,
            inner,
        })
    }

    pub fn warehouse(&self) -> &str {
        self.warehouse.as_str()
    }

    pub fn default_location(
        warehouse: &str,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<String, IoError> {
        let warehouse = String::from(StorageLocation::parse_s3_warehouse(warehouse)?);
        let ident = build_ident(namespace, name)?;
        let cat =
            S3CasCatalog::new(&warehouse, Arc::new(store::NoopCasStore)).map_err(map_cas_error)?;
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
        let location = Self::default_location(self.warehouse(), namespace, name)?;
        let occupied = if crate::is_remote_uri(&location) {
            let store = OpenDalObjectStore::with_credentials_for_host(
                Arc::clone(&self.host),
                self.credentials.clone(),
            );
            let loc_check = location.clone();
            match run_io_for_host(&self.host, &self.io, async move {
                store.list_entries(&loc_check, false).await
            }) {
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
                    let suffix = crate::iceberg::writer::prepare::new_table_uuid();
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
            match self.inner.create_namespace(&ns, BTreeMap::new()) {
                Ok(_) => {}
                Err(err) if is_namespace_already_exists(&err) => {}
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

    pub(crate) fn registered_namespaces(&self) -> exn::Result<BTreeSet<Vec<String>>, IoError> {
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

    pub(crate) fn local_tables(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut out = Vec::new();
        if self.warehouse.is_remote() {
            return Ok(out);
        }
        let root = crate::local_path_from_location(self.warehouse())?;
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

    pub(crate) fn pointer_write_count(&self, ident: &TableIdent) -> u64 {
        let Ok(relative) = self.encoded_table_relative_path(ident) else {
            return 0;
        };
        let pointer_path = format!("{}/_catalog/tables/{relative}.json", self.warehouse);
        self.pointer_writes.count(&pointer_path)
    }

    /// Computes the deterministic catalog-encoded `<ns>/<name>` path without the per-table UUID
    /// suffix that `S3CasCatalog::default_table_location` appends for fresh table roots.
    pub(crate) fn encoded_table_relative_path(
        &self,
        ident: &TableIdent,
    ) -> exn::Result<String, IoError> {
        let default_loc = self.with_cas_err(|inner| inner.default_table_location(ident))?;
        let relative = default_loc
            .strip_prefix(self.warehouse())
            .and_then(|p| p.strip_prefix('/'))
            .ok_or_else(|| IoError::access_denied("Invalid table location"))?;
        Ok(strip_uuid_v4_suffix(relative).to_owned())
    }

    pub(crate) fn check_not_catalog_metadata(
        &self,
        location: &StorageLocation,
    ) -> exn::Result<(), IoError> {
        let catalog_root = StorageLocation::parse(&format!("{}/_catalog", self.warehouse))?;
        if *location == self.warehouse
            || *location == catalog_root
            || location.is_child_of(&catalog_root)
            || catalog_root.is_child_of(location)
        {
            exn::bail!(IoError::access_denied(
                "Table location cannot overlap the warehouse root or _catalog metadata directory"
            ));
        }
        Ok(())
    }

    pub(crate) fn check_warehouse_child(
        &self,
        location: &StorageLocation,
    ) -> exn::Result<(), IoError> {
        if location
            .relative_to(&self.warehouse)
            .is_none_or(|path| path == "_catalog" || path.starts_with("_catalog/"))
        {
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
        let store: Arc<dyn crate::ObjectStore> =
            Arc::new(OpenDalObjectStore::with_credentials_for_host(
                Arc::clone(&self.host),
                self.credentials.clone(),
            ));
        IcebergTableMetadata::load_from_store(&store, metadata_location)
    }
}

pub(crate) fn strip_uuid_v4_suffix(path: &str) -> &str {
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
    let bytes = uuid.as_bytes();
    let is_uuid_v4 = uuid.split('-').map(str::len).eq([8, 4, 4, 4, 12])
        && bytes.iter().all(|&b| b == b'-' || b.is_ascii_hexdigit())
        && bytes[14] == b'4'
        && matches!(bytes[19], b'8' | b'9' | b'a' | b'b' | b'A' | b'B');
    if is_uuid_v4 { prefix } else { path }
}

pub(crate) fn schema_to_generic_column_specs(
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

pub(crate) fn build_namespace(levels: &[String]) -> exn::Result<Namespace, IoError> {
    Namespace::new(levels.iter().cloned()).map_err(map_cas_error)
}

pub(crate) fn build_ident(namespace: &[String], name: &str) -> exn::Result<TableIdent, IoError> {
    let ns = build_namespace(namespace)?;
    TableIdent::new(ns, name).map_err(map_cas_error)
}

const fn error_code_to_store_kind(code: ErrorCode) -> CatalogStoreErrorKind {
    match code {
        ErrorCode::InvalidSql
        | ErrorCode::AmbiguousColumn
        | ErrorCode::TypeMismatch
        | ErrorCode::Overflow
        | ErrorCode::DivisionByZero
        | ErrorCode::InvalidRequest => CatalogStoreErrorKind::InvalidInput,
        ErrorCode::TableNotFound => CatalogStoreErrorKind::NotFound,
        ErrorCode::AuthRequired => CatalogStoreErrorKind::AuthRequired,
        ErrorCode::AccessDenied => CatalogStoreErrorKind::AccessDenied,
        ErrorCode::CasConflict | ErrorCode::Conflict => CatalogStoreErrorKind::Conflict,
        ErrorCode::Expired => CatalogStoreErrorKind::Expired,
        ErrorCode::QuotaExceeded => CatalogStoreErrorKind::QuotaExceeded,
        ErrorCode::Timeout => CatalogStoreErrorKind::Timeout,
        ErrorCode::Cancelled => CatalogStoreErrorKind::Cancelled,
        ErrorCode::MemoryLimitExceeded => CatalogStoreErrorKind::MemoryLimitExceeded,
        ErrorCode::Transport => CatalogStoreErrorKind::Transport,
        ErrorCode::DataCorruption => CatalogStoreErrorKind::DataCorruption,
        ErrorCode::CommitUnknown => CatalogStoreErrorKind::CommitUnknown,
        _ => CatalogStoreErrorKind::Internal,
    }
}

pub(crate) const fn store_kind_to_error_code(kind: CatalogStoreErrorKind) -> ErrorCode {
    match kind {
        CatalogStoreErrorKind::InvalidInput => ErrorCode::InvalidSql,
        CatalogStoreErrorKind::NotFound => ErrorCode::TableNotFound,
        CatalogStoreErrorKind::AuthRequired => ErrorCode::AuthRequired,
        CatalogStoreErrorKind::AccessDenied => ErrorCode::AccessDenied,
        CatalogStoreErrorKind::Conflict => ErrorCode::CasConflict,
        CatalogStoreErrorKind::Expired => ErrorCode::Expired,
        CatalogStoreErrorKind::QuotaExceeded => ErrorCode::QuotaExceeded,
        CatalogStoreErrorKind::Timeout => ErrorCode::Timeout,
        CatalogStoreErrorKind::Cancelled => ErrorCode::Cancelled,
        CatalogStoreErrorKind::MemoryLimitExceeded => ErrorCode::MemoryLimitExceeded,
        CatalogStoreErrorKind::Transport => ErrorCode::Transport,
        CatalogStoreErrorKind::DataCorruption => ErrorCode::DataCorruption,
        CatalogStoreErrorKind::CommitUnknown => ErrorCode::CommitUnknown,
        CatalogStoreErrorKind::Internal => ErrorCode::Internal,
    }
}

pub(crate) fn io_to_store_err(err: exn::Exn<IoError>) -> CatalogStoreError {
    CatalogStoreError::with_code(
        error_code_to_store_kind(err.code),
        u32::from(err.code.as_u8()),
        err.message.clone(),
    )
}

pub(crate) fn is_namespace_already_exists(err: &CatalogStoreError) -> bool {
    matches!(
        err.as_s3_cas_error(),
        Some(S3CasError::NamespaceAlreadyExists(_))
    )
}

pub(crate) fn is_table_not_found(err: &CatalogStoreError) -> bool {
    matches!(err.as_s3_cas_error(), Some(S3CasError::TableNotFound(_)))
}

pub(crate) fn is_view_not_found(err: &CatalogStoreError) -> bool {
    matches!(err.as_catalog_error(), Some(CatalogError::NotFound(_)))
}

/// Ensures an unresolved commit failure is surfaced as non-retryable [`ErrorCode::CommitUnknown`]
/// while preserving the original error frame as its cause.
pub(crate) fn ensure_commit_unknown(error: exn::Exn<IoError>) -> exn::Exn<IoError> {
    if error.code == ErrorCode::CommitUnknown {
        return error;
    }
    let detail = error.message.clone();
    error.raise(IoError::commit_unknown(format!(
        "Commit outcome unknown: {detail}"
    )))
}

fn format_metadata_corruption(prefix: &str, meta_loc: &str, detail: &str) -> IoError {
    let label = crate::redact_uri(meta_loc);
    let local_path = crate::local_path_from_location(meta_loc)
        .ok()
        .map(|p| p.to_string_lossy().into_owned());
    let already_has_path = detail.contains(meta_loc)
        || detail.contains(&label)
        || local_path.as_deref().is_some_and(|p| {
            // File URIs use forward slashes, but the local store reports
            // the canonical Windows path with native separators.
            detail.contains(p) || (cfg!(windows) && detail.contains(&p.replace('/', "\\")))
        });
    let msg = if already_has_path {
        format!("{prefix}: {detail}")
    } else {
        format!("{prefix} {label}: {detail}")
    };
    IoError::data_corruption(msg)
}

pub(crate) fn map_cas_error(err: CatalogStoreError) -> exn::Exn<IoError> {
    if err.is_uncertain() {
        return IoError::commit_unknown(err.to_string()).into();
    }
    if let Some(catalog) = err.as_catalog_error() {
        return crate::iceberg::ownership::catalog_error(catalog).into();
    }
    match err.as_s3_cas_error() {
        Some(S3CasError::MissingMetadata {
            metadata_location,
            detail,
            ..
        }) => {
            format_metadata_corruption("Missing Iceberg TableMetadata", metadata_location, detail)
                .into()
        }
        Some(S3CasError::InvalidMetadata { path, detail }) => {
            format_metadata_corruption("Failed to parse Iceberg TableMetadata", path, detail).into()
        }
        _ => {
            let code = err
                .code()
                .and_then(|c| u8::try_from(c).ok())
                .and_then(ErrorCode::from_u8)
                .unwrap_or_else(|| store_kind_to_error_code(err.kind()));
            IoError::new(code, err.to_string()).into()
        }
    }
}

#[cfg(feature = "test-utils")]
pub fn map_cas_error_for_test(err: CatalogStoreError) -> exn::Exn<IoError> {
    map_cas_error(err)
}
