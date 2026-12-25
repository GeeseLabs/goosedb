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

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::DurabilityUncertain;
use goose_iceberg_catalog::LoadedView;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::s3_cas::CommittedTable;
use goose_iceberg_catalog::s3_cas::LoadedNamespace;
use goose_iceberg_catalog::s3_cas::LoadedTable;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::NamespacePropertiesUpdate;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::TableMetadata;
use goose_ir::ErrorCode;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use super::metadata::IcebergTableMetadata;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::object_store::run_cleanup_io;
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

struct OpenDalCasStore {
    store: OpenDalObjectStore,
    credentials: StorageCredentials,
    maintain_only: bool,
}

impl OpenDalCasStore {
    fn new(credentials: StorageCredentials) -> Self {
        let store = OpenDalObjectStore::with_credentials(credentials.clone());
        Self {
            store,
            credentials,
            maintain_only: false,
        }
    }

    fn new_for_maintain(credentials: StorageCredentials) -> Self {
        let store = OpenDalObjectStore::with_credentials_for_maintain(credentials.clone());
        Self {
            store,
            credentials,
            maintain_only: true,
        }
    }

    /// Decides a conditional write that did not report success. The client repeats a request
    /// whose response was lost, so the repetition can fail its condition because the first copy
    /// took effect. The catalog deletes the staged metadata file after a conflict, which would
    /// leave the published pointer without its table.
    ///
    /// Only content that no other writer produces identifies a write: a metadata file, or a
    /// pointer to one. Namespace markers are all alike and keep the reported outcome.
    fn settle(
        &self,
        path: &str,
        payload: &[u8],
        outcome: exn::Result<Option<String>, IoError>,
    ) -> anyhow::Result<ConditionalWrite> {
        let failure = match outcome {
            Ok(Some(etag)) => return Ok(ConditionalWrite::Written { etag }),
            Ok(None) => None,
            Err(error) => Some(io_to_anyhow(error)),
        };
        let target = json_str(payload, "metadata_location");
        if target.is_none() && !path.ends_with(".metadata.json") {
            return failure.map_or(Ok(ConditionalWrite::PreconditionFailed), Err);
        }
        match (self.landed(path, payload, target.as_deref()), failure) {
            (Ok(Some(etag)), _) => Ok(ConditionalWrite::Written { etag }),
            (Ok(None), None) => Ok(ConditionalWrite::PreconditionFailed),
            // The outcome stays unknown, so the caller keeps every file it may refer to.
            (_, Some(failure)) | (Err(failure), None) => Err(failure),
        }
    }

    /// The ETag of `path` if it holds `payload`. A pointer that already moved on from `target`
    /// also proves the write, but has no ETag another commit could build on.
    fn landed(
        &self,
        path: &str,
        payload: &[u8],
        target: Option<&str>,
    ) -> anyhow::Result<Option<String>> {
        let store = self.store.clone();
        let key = path.to_owned();
        let current = run_cleanup_io(async move { store.read_with_etag(&key).await });
        let Some((etag, current)) = current.map_err(io_to_anyhow)? else {
            return Ok(None);
        };
        if current == payload {
            return Ok(Some(etag));
        }
        let Some(target) = target else {
            return Ok(None);
        };
        let superseded = || Ok(Some("superseded".to_owned()));
        if json_str(&current, "previous_metadata_location").as_deref() == Some(target) {
            return superseded();
        }
        let Some(head) = json_str(&current, "metadata_location") else {
            return Ok(None);
        };
        self.validate_object_path(&head)?;
        let store = self.store.clone();
        let head_key = head.clone();
        let metadata = run_cleanup_io(async move { store.read_all(&head_key).await });
        let metadata: serde_json::Value = serde_json::from_slice(&metadata.map_err(io_to_anyhow)?)
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to parse Iceberg TableMetadata {}: {e}",
                    crate::redact_uri(&head)
                )
            })?;
        let mut log = metadata["metadata-log"].as_array().into_iter().flatten();
        if log.any(|entry| entry["metadata-file"] == target) {
            return superseded();
        }
        Ok(None)
    }
}

/// A string field of a JSON object.
fn json_str(bytes: &[u8], field: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    value.get(field)?.as_str().map(str::to_owned)
}

impl ObjectIO for OpenDalCasStore {
    fn validate_object_path(&self, path: &str) -> anyhow::Result<()> {
        if !is_s3_warehouse_uri(path) {
            anyhow::bail!("invalid S3 object path: {}", crate::redact_uri(path));
        }
        self.credentials
            .location_policy()
            .check_read_path(path)
            .map_err(io_to_anyhow)?;
        Ok(())
    }

    fn get(&self, path: &str) -> anyhow::Result<Vec<u8>> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let bytes = run_io(async move { store.read_all(&key).await }).map_err(io_to_anyhow)?;
        Ok(bytes.to_vec())
    }

    fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        if paths.len() == 1 {
            return Ok(vec![self.get(paths[0])?]);
        }
        let mut unique: Vec<String> = Vec::new();
        let mut index_by_path: HashMap<&str, usize> = HashMap::with_capacity(paths.len());
        let mut order: Vec<usize> = Vec::with_capacity(paths.len());
        for &path in paths {
            self.validate_object_path(path)?;
            let idx = *index_by_path.entry(path).or_insert_with(|| {
                let next = unique.len();
                unique.push(path.to_owned());
                next
            });
            order.push(idx);
        }
        let width = crate::ObjectStoreScanOptions::default()
            .io_concurrency
            .max(1);
        let mut fetched: Vec<Vec<u8>> = Vec::with_capacity(unique.len());
        for wave in unique.chunks(width) {
            let store = self.store.clone();
            let keys: Vec<String> = wave.to_vec();
            let batch = run_io(async move {
                let reads = keys
                    .iter()
                    .map(
                        |key| -> crate::BoxFuture<'_, exn::Result<bytes::Bytes, IoError>> {
                            let store = &store;
                            Box::pin(async move { store.read_all(key).await })
                        },
                    )
                    .collect();
                crate::object_store::JoinAllResults::new(reads).await
            })
            .map_err(io_to_anyhow)?;
            fetched.extend(batch.into_iter().map(|b| b.to_vec()));
        }
        if unique.len() == paths.len() {
            return Ok(fetched);
        }
        Ok(order.into_iter().map(|idx| fetched[idx].clone()).collect())
    }

    fn put(&self, path: &str, bytes: &[u8]) -> anyhow::Result<()> {
        self.validate_object_path(path)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(path).map_err(io_to_anyhow)?;
        } else {
            policy.check_write_path(path).map_err(io_to_anyhow)?;
        }
        let store = self.store.clone();
        let key = path.to_owned();
        let payload = bytes.to_vec();
        match run_io(async move { store.write_if_not_exists(&key, payload).await }) {
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::CasConflict => {
                let existing = self.get(path)?;
                if existing == bytes {
                    Ok(())
                } else {
                    Err(io_to_anyhow(err))
                }
            }
            Err(err) => Err(io_to_anyhow(err)),
        }
    }
}

impl CasObjectStore for OpenDalCasStore {
    fn exists(&self, key: &str) -> Result<bool, S3CasError> {
        self.validate_object_path(key).map_err(S3CasError::from)?;
        let store = self.store.clone();
        let key = key.to_owned();
        run_io(async move { store.object_exists(&key).await })
            .map_err(|err| S3CasError::from(io_to_anyhow(err)))
    }

    fn get_with_etag(&self, path: &str) -> anyhow::Result<Option<VersionedObject>> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let found =
            run_io(async move { store.read_with_etag(&key).await }).map_err(io_to_anyhow)?;
        Ok(found.map(|(etag, bytes)| VersionedObject {
            etag,
            bytes: bytes.to_vec(),
        }))
    }

    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let payload = bytes.to_vec();
        let outcome = run_io(async move {
            store
                .write_if_not_exists_returning_etag(&key, payload)
                .await
        });
        self.settle(path, bytes, outcome)
    }

    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> anyhow::Result<ConditionalWrite> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let etag = expected_etag.to_owned();
        let payload = bytes.to_vec();
        let outcome = run_io(async move {
            store
                .write_if_match_returning_etag(&key, &etag, payload)
                .await
        });
        self.settle(path, bytes, outcome)
    }

    fn delete(&self, path: &str) -> anyhow::Result<()> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        match run_io(async move { store.delete_object(&key).await }) {
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::TableNotFound => Ok(()),
            Err(err) => Err(io_to_anyhow(err)),
        }
    }

    fn delete_many(&self, keys: &[String]) -> Result<(), S3CasError> {
        if keys.is_empty() {
            return Ok(());
        }
        if keys.len() == 1 {
            return self.delete(&keys[0]).map_err(S3CasError::from);
        }
        for key in keys {
            self.validate_object_path(key).map_err(S3CasError::from)?;
        }
        let width = crate::ObjectStoreScanOptions::default()
            .io_concurrency
            .max(1);
        for wave in keys.chunks(width) {
            let store = self.store.clone();
            let batch = wave.to_vec();
            run_io(async move {
                let deletes = batch
                    .iter()
                    .map(|key| -> crate::BoxFuture<'_, exn::Result<(), IoError>> {
                        let store = &store;
                        Box::pin(async move {
                            match store.delete_object(key).await {
                                Ok(()) => Ok(()),
                                Err(err) if err.code == ErrorCode::TableNotFound => Ok(()),
                                Err(err) => Err(err),
                            }
                        })
                    })
                    .collect();
                crate::object_store::JoinAllResults::new(deletes)
                    .await
                    .map(|_| ())
            })
            .map_err(|err| S3CasError::from(io_to_anyhow(err)))?;
        }
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        self.credentials
            .location_policy()
            .check_read_path(prefix)
            .map_err(io_to_anyhow)?;
        let store = self.store.clone();
        let key = prefix.to_owned();
        let entries = match run_io(async move { store.list_entries(&key, true).await }) {
            Ok(entries) => entries,
            Err(err) if err.code == ErrorCode::TableNotFound => return Ok(Vec::new()),
            Err(err) => return Err(io_to_anyhow(err)),
        };
        let mut paths: Vec<String> = entries
            .into_iter()
            .filter(|e| !e.is_dir && e.uri.starts_with(prefix))
            .map(|e| e.uri)
            .collect();
        paths.sort();
        Ok(paths)
    }
}

/// Thin `goose-io` adapter over `goose_iceberg_catalog::S3CasCatalog`.
#[derive(Clone)]
pub struct S3CasCatalogAdapter {
    warehouse: String,
    credentials: StorageCredentials,
    inner: S3CasCatalog,
}

impl S3CasCatalogAdapter {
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
        let warehouse = canonical_s3_warehouse(warehouse)?;
        credentials.location_policy().check_read_path(&warehouse)?;
        let store: Arc<dyn CasObjectStore> = if is_s3_warehouse_uri(&warehouse) {
            if maintain_only {
                Arc::new(OpenDalCasStore::new_for_maintain(credentials.clone()))
            } else {
                Arc::new(OpenDalCasStore::new(credentials.clone()))
            }
        } else if maintain_only {
            Arc::new(
                super::local_fs_cas_store::LocalFsCasStore::new_for_maintain(
                    &warehouse,
                    credentials.clone(),
                )?,
            )
        } else {
            Arc::new(super::local_fs_cas_store::LocalFsCasStore::new(
                &warehouse,
                credentials.clone(),
            )?)
        };
        let inner = S3CasCatalog::new(&warehouse, store).map_err(map_cas_error)?;
        Ok(Self {
            warehouse,
            credentials,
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
        let warehouse = canonical_s3_warehouse(warehouse)?;
        let ident = build_ident(namespace, name)?;
        let dummy = Arc::new(OpenDalCasStore::new(StorageCredentials::default()));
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
        let metadata = format!("{location}/metadata/");
        let occupied = if crate::is_remote_uri(&location) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            match run_io(async move { store.list_entries(&metadata, false).await }) {
                Ok(entries) => !entries.is_empty(),
                Err(error) if error.code == ErrorCode::TableNotFound => false,
                Err(error) => return Err(error),
            }
        } else {
            crate::local_path_from_location(&metadata)?.is_dir()
        };
        if !occupied {
            return Ok(location);
        }
        // Files alone may be left over from DROP TABLE. Only a live table keeps its location.
        for ns in self.registered_namespaces()? {
            for table in self.list_tables(&ns)? {
                let Some(loaded) = self.load_table(&ns, &table)? else {
                    continue;
                };
                let used = loaded.metadata.json()["location"].as_str();
                if used.is_some_and(|used| crate::same_storage_location(used, &location)) {
                    let suffix = super::writer::prepare::new_table_uuid();
                    return Ok(format!("{location}-{suffix}"));
                }
            }
        }
        Ok(location)
    }

    pub fn create_namespace(
        &self,
        namespace: &[String],
        properties: BTreeMap<String, String>,
    ) -> exn::Result<LoadedNamespace, IoError> {
        let ns = build_namespace(namespace)?;
        self.inner
            .create_namespace(&ns, properties)
            .map_err(map_cas_error)
    }

    /// Creates each missing prefix level in `namespace` idempotently.
    pub fn ensure_namespace_path(&self, namespace: &[String]) -> exn::Result<(), IoError> {
        if namespace.is_empty() {
            exn::bail!(IoError::invalid_sql("Iceberg namespace cannot be empty"));
        }
        for depth in 1..=namespace.len() {
            let ns = build_namespace(&namespace[..depth])?;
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
        let _guard = ClearLastIoError::enter();
        let ns = build_namespace(namespace)?;
        self.inner.namespace_exists(&ns).map_err(map_cas_error)
    }

    pub fn load_namespace_properties(
        &self,
        namespace: &[String],
    ) -> exn::Result<BTreeMap<String, String>, IoError> {
        let ns = build_namespace(namespace)?;
        self.inner
            .load_namespace_properties(&ns)
            .map_err(map_cas_error)
    }

    pub fn update_namespace_properties(
        &self,
        namespace: &[String],
        updates: BTreeMap<String, String>,
        removals: &[String],
    ) -> exn::Result<NamespacePropertiesUpdate, IoError> {
        let ns = build_namespace(namespace)?;
        self.inner
            .update_namespace_properties(&ns, updates, removals)
            .map_err(map_cas_error)
    }

    pub fn list_namespaces(
        &self,
        parent: Option<&[String]>,
    ) -> exn::Result<Vec<Vec<String>>, IoError> {
        let parent_ns = parent.map(build_namespace).transpose()?;
        let found = self
            .inner
            .list_namespaces(parent_ns.as_ref())
            .map_err(map_cas_error)?;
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
        let mut stack = self.inner.list_namespaces(None).map_err(map_cas_error)?;
        while let Some(ns) = stack.pop() {
            let children = self
                .inner
                .list_namespaces(Some(&ns))
                .map_err(map_cas_error)?;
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
        self.inner.drop_namespace(&ns).map_err(map_cas_error)
    }

    pub fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        metadata: &TableMetadata,
    ) -> exn::Result<CommittedTable, IoError> {
        let ident = build_ident(namespace, name)?;
        self.inner
            .create_table(&ident, metadata)
            .map_err(map_cas_error)
    }

    fn table_metadata_location(&self, ident: &TableIdent) -> Option<String> {
        let default_loc = self.inner.default_table_location(ident).ok()?;
        let relative = default_loc
            .strip_prefix(&self.warehouse)?
            .strip_prefix('/')?;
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
                || local_path.as_deref().is_some_and(|p| detail.contains(p));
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

    pub fn load_table(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedTable>, IoError> {
        let ident = build_ident(namespace, name)?;
        if self.inner.view_exists(&ident).map_err(map_cas_error)? {
            self.inner.resolve_object(&ident).map_err(map_cas_error)?;
            return Ok(None);
        }
        match self.inner.load_table(&ident) {
            Ok(loaded) => Ok(Some(loaded)),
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
        let location = self
            .inner
            .default_table_location(&ident)
            .map_err(map_cas_error)?;
        let root = crate::local_path_from_location(&self.warehouse)?;
        let dir = crate::local_path_from_location(&location)?.join("metadata");
        let relative = location
            .strip_prefix(&self.warehouse)
            .and_then(|p| p.strip_prefix('/'))
            .ok_or_else(|| IoError::access_denied("Invalid table location"))?;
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
        let _guard = ClearLastIoError::enter();
        let ident = build_ident(namespace, name)?;
        self.inner.table_exists(&ident).map_err(map_cas_error)
    }

    pub fn list_tables(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let ns = build_namespace(namespace)?;
        let tables = self.inner.list_tables(&ns).map_err(map_cas_error)?;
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
        self.inner
            .commit_table_with_origin(
                &ident,
                expected_etag,
                next,
                &super::ownership::write_origin(origin),
            )
            .map_err(|err| self.map_table_error(&ident, err, false))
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
        let _guard = ClearLastIoError::enter();
        let ident = build_ident(namespace, name)?;
        let options = CommitOptions::new()
            .with_write_origin(super::ownership::write_origin(origin))
            .with_strict_history_validation(strict_history_validation);
        self.inner
            .commit_table_from_loaded(&ident, loaded, next, &options)
            .map_err(|err| self.map_table_error(&ident, err.into(), false))
    }

    pub fn drop_table(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
    ) -> exn::Result<(), IoError> {
        let _guard = ClearLastIoError::enter();
        let ident = build_ident(namespace, name)?;
        self.inner
            .drop_table(&ident, purge)
            .map_err(|err| self.map_table_error(&ident, err, false))
    }

    /// Drops a table after checking the caller against the current catalog metadata.
    pub fn drop_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
        origin: &goose_ir::WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let _guard = ClearLastIoError::enter();
        let ident = build_ident(namespace, name)?;
        self.inner
            .drop_table_with_origin(&ident, purge, &super::ownership::write_origin(origin))
            .map_err(|err| self.map_table_error(&ident, err, false))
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
        self.inner
            .rename_table(&from, &to)
            .map_err(|err| self.map_table_error(&from, err, false))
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
        self.inner
            .rename_table_with_origin(&from, &to, &super::ownership::write_origin(origin))
            .map_err(|err| self.map_table_error(&from, err, false))
    }

    /// Creates a view. A table or view with the same name makes this fail as already existing.
    pub fn create_view(
        &self,
        namespace: &[String],
        name: &str,
        request: CreateViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = build_ident(namespace, name)?;
        self.inner
            .create_view(&ident, request)
            .map_err(map_cas_error)
    }

    /// Loads a view with its ETag, or `None` when no view has this name.
    pub fn load_view(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedView>, IoError> {
        let ident = build_ident(namespace, name)?;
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
        self.inner
            .replace_view_with_origin(&ident, request, &super::ownership::write_origin(origin))
            .map_err(map_cas_error)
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
        self.inner
            .drop_view_with_origin(
                &build_ident(namespace, name)?,
                &super::ownership::write_origin(origin),
            )
            .map_err(map_cas_error)
    }
    pub fn drop_view_if_match_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        tag: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.inner
            .drop_view_if_match_with_origin(
                &build_ident(namespace, name)?,
                tag,
                &super::ownership::write_origin(origin),
            )
            .map_err(map_cas_error)
    }

    pub fn view_exists(&self, namespace: &[String], name: &str) -> exn::Result<bool, IoError> {
        let _guard = ClearLastIoError::enter();
        let ident = build_ident(namespace, name)?;
        self.inner.view_exists(&ident).map_err(map_cas_error)
    }

    pub fn list_views(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let ns = build_namespace(namespace)?;
        if !self.namespace_exists(namespace)? {
            return Ok(Vec::new());
        }
        let views = self.inner.list_views(&ns).map_err(map_cas_error)?;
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
        self.create_table(namespace, name, &parsed)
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
        let existing = self.load_table(namespace, name)?;
        if self.view_exists(namespace, name)? {
            exn::bail!(IoError::cas_conflict("View already exists"))
        }
        if existing.is_none() && self.discover(namespace, name)?.is_some() {
            exn::bail!(IoError::invalid_sql(
                "REGISTER TABLE before writing a discovered Iceberg table"
            ))
        }
        let base = match existing {
            Some(loaded) => {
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

pub(crate) struct S3CasCommit {
    catalog: S3CasCatalogAdapter,
    namespace: Vec<String>,
    name: String,
    previous: Option<LoadedTable>,
    write_origin: WriteOriginWire,
    /// Whether the table changed between binding and opening.
    stale: bool,
}

/// Whether the catalog holds a snapshot whose publication reported a conflict.
pub(crate) enum ConflictOutcome {
    /// A repeated conditional write lost to its own first attempt.
    Landed,
    NotCommitted,
    /// The pointer is gone, names another table, or could not be read.
    Unknown,
}

impl S3CasCommit {
    /// Loads the table a write is bound to. A table that changed since binding conflicts
    /// unless `rebase` lets the write build on the newer revision of the same table.
    pub(crate) fn open(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        rebase: bool,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(target, location, credentials, rebase, true)
    }

    /// Loads the table a metadata change is bound to. Concurrent schema or partition edits on
    /// the same table may be rebased; a dropped or replaced table is final.
    pub(crate) fn open_altered(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_inner(target, location, credentials, true, false)
    }

    fn open_inner(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        rebase: bool,
        same_layout: bool,
    ) -> exn::Result<Self, IoError> {
        let catalog = S3CasCatalogAdapter::open(&target.warehouse, credentials.clone())?;
        let canonical = canonical_s3_warehouse(location)?;
        catalog.check_warehouse_child(&canonical)?;
        let previous = catalog.load_table(&target.namespace, &target.name)?;
        let mut stale = false;
        let matches = match (&previous, &target.base) {
            (None, None) => true,
            (Some(loaded), Some((expected_etag, expected_meta))) => {
                let table_loc = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim_end_matches('/'))
                    .unwrap_or_default();
                let current = loaded.etag == *expected_etag
                    && loaded.pointer.metadata_location == *expected_meta;
                if table_loc == canonical && !current && rebase {
                    // The binding names a revision. Its metadata file identifies the table.
                    let bound = catalog
                        .load_goose_metadata(expected_meta)
                        .map_err(|error| {
                            error.raise(IoError::cas_conflict(
                            "Iceberg catalog table changed since binding and its bound revision \
                             is unavailable",
                        ))
                        })?;
                    let latest = goose_metadata(loaded)?;
                    if same_layout {
                        check_rebase(&bound, &latest)?;
                    } else if bound.table_uuid != latest.table_uuid
                        || bound.location.trim_end_matches('/')
                            != latest.location.trim_end_matches('/')
                    {
                        exn::bail!(IoError::cas_conflict(
                            "Iceberg catalog table was replaced during the write"
                        ));
                    }
                    stale = true;
                }
                table_loc == canonical && (current || stale)
            }
            _ => false,
        };
        if !matches {
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog table changed since binding"
            ));
        }
        Ok(Self {
            catalog,
            namespace: target.namespace.clone(),
            name: target.name.clone(),
            previous,
            write_origin: WriteOriginWire::Adhoc,
            stale,
        })
    }

    /// Whether a replayed statement could already have published its files.
    pub(crate) fn is_stale(&self) -> bool {
        self.stale
    }

    pub(crate) fn with_write_origin(mut self, origin: &WriteOriginWire) -> Self {
        self.write_origin = origin.clone();
        self
    }

    /// Replaces the base revision after a conflict, even if its columns changed. A dropped or
    /// recreated table is final.
    pub(crate) fn reload_altered(&mut self) -> exn::Result<(), IoError> {
        let latest = self.catalog.load_table(&self.namespace, &self.name)?;
        let uuid = |table: &Option<LoadedTable>| {
            let table = table.as_ref()?;
            Some(table.metadata.json()["table-uuid"].clone())
        };
        if latest.is_none() || uuid(&latest) != uuid(&self.previous) {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg table '{}.{}' was dropped or replaced during the write",
                self.namespace.join("."),
                self.name
            )));
        }
        self.previous = latest;
        self.stale = true;
        Ok(())
    }

    pub(crate) fn existing(
        &self,
    ) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
        self.previous
            .as_ref()
            .map(|loaded| {
                let meta = goose_metadata(loaded)?;
                Ok((
                    loaded.pointer.metadata_version,
                    loaded.pointer.metadata_location.clone(),
                    meta,
                ))
            })
            .transpose()
    }

    /// Replaces the base revision after a conflict. A dropped, recreated or altered table is
    /// final.
    pub(crate) fn reload(&mut self) -> exn::Result<(), IoError> {
        let latest = self.catalog.load_table(&self.namespace, &self.name)?;
        let (Some(previous), Some(current)) = (&self.previous, &latest) else {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg table '{}.{}' was created or dropped during the write",
                self.namespace.join("."),
                self.name
            )));
        };
        check_rebase(&goose_metadata(previous)?, &goose_metadata(current)?)?;
        self.previous = latest;
        self.stale = true;
        Ok(())
    }

    /// Looks for `snapshot_id` in the current revision after its publication conflicted.
    pub(crate) fn conflict_outcome(&self, snapshot_id: i64) -> ConflictOutcome {
        let uuid = |table: &LoadedTable| table.metadata.json()["table-uuid"].clone();
        let Ok(latest) = self.catalog.load_table(&self.namespace, &self.name) else {
            return ConflictOutcome::Unknown;
        };
        match (&self.previous, latest) {
            (_, Some(latest)) if latest.metadata.snapshots().contains_key(&snapshot_id) => {
                ConflictOutcome::Landed
            }
            (Some(previous), Some(latest)) if uuid(previous) == uuid(&latest) => {
                ConflictOutcome::NotCommitted
            }
            _ => ConflictOutcome::Unknown,
        }
    }

    pub(crate) fn publish(&self, bytes: Vec<u8>) -> exn::Result<String, IoError> {
        let next = TableMetadata::parse(&bytes).map_err(map_cas_error)?;
        let metadata_location = match &self.previous {
            Some(loaded) => {
                // Replayed or rebased writes may reference worker files that an earlier attempt
                // already published; enforce full history validation to reject duplicate live
                // files.
                let committed = self.catalog.commit_table_from_loaded_with_options(
                    &self.namespace,
                    &self.name,
                    loaded,
                    &next,
                    &self.write_origin,
                    self.stale,
                )?;
                committed.pointer.metadata_location
            }
            None => {
                self.catalog.ensure_namespace_path(&self.namespace)?;
                self.catalog
                    .create_table(&self.namespace, &self.name, &next)?
                    .pointer
                    .metadata_location
            }
        };
        Ok(metadata_location)
    }
}

pub(super) fn goose_metadata(loaded: &LoadedTable) -> exn::Result<IcebergTableMetadata, IoError> {
    let raw = std::str::from_utf8(&loaded.raw_metadata).map_err(|e| {
        IoError::data_corruption(format!(
            "Iceberg TableMetadata {} is not UTF-8: {e}",
            crate::redact_uri(&loaded.pointer.metadata_location)
        ))
    })?;
    IcebergTableMetadata::parse_and_validate(raw, &loaded.pointer.metadata_location)
}

/// Data files staged for the revision `bound` can join `latest` only in the same table with the
/// same columns. Their field IDs and statistics refer to the bound schema.
fn check_rebase(
    bound: &IcebergTableMetadata,
    latest: &IcebergTableMetadata,
) -> exn::Result<(), IoError> {
    if bound.table_uuid != latest.table_uuid
        || bound.location.trim_end_matches('/') != latest.location.trim_end_matches('/')
    {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table was replaced during the write"
        ));
    }
    let (before, after) = (bound.current_schema()?, latest.current_schema()?);
    let unchanged = before.fields.len() == after.fields.len()
        && before.fields.iter().zip(&after.fields).all(|(a, b)| {
            a.id == b.id
                && a.name == b.name
                && a.field_type == b.field_type
                && a.required == b.required
        });
    if !unchanged {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table schema changed during the write"
        ));
    }
    let same_spec = bound.default_spec_id == latest.default_spec_id
        && match (
            bound.active_partition_spec()?,
            latest.active_partition_spec()?,
        ) {
            (None, None) => true,
            (Some(before), Some(after)) => {
                before.fields.len() == after.fields.len()
                    && before.fields.iter().zip(&after.fields).all(|(a, b)| {
                        a.source_id == b.source_id
                            && a.source_ids == b.source_ids
                            && a.field_id == b.field_id
                            && a.name == b.name
                            && a.transform == b.transform
                    })
            }
            _ => false,
        };
    if !same_spec {
        exn::bail!(IoError::cas_conflict(
            "Iceberg catalog table partition spec changed during the write"
        ));
    }
    if latest.last_sequence_number < bound.last_sequence_number {
        exn::bail!(IoError::data_corruption(
            "Iceberg catalog table sequence number moved backwards"
        ));
    }
    Ok(())
}

fn build_namespace(levels: &[String]) -> exn::Result<Namespace, IoError> {
    Namespace::new(levels.iter().cloned()).map_err(map_cas_error)
}

fn build_ident(namespace: &[String], name: &str) -> exn::Result<TableIdent, IoError> {
    let ns = build_namespace(namespace)?;
    TableIdent::new(ns, name).map_err(map_cas_error)
}

pub(super) fn pinned_write_metadata(
    root: &str,
    metadata: &str,
    kind: IcebergCatalogKind,
    credentials: &StorageCredentials,
) -> exn::Result<super::metadata::IcebergTableMetadata, IoError> {
    let path = if kind == IcebergCatalogKind::Rest {
        // The catalog names its metadata files and may keep them on any storage service.
        metadata.to_owned()
    } else {
        let path = canonical_s3_warehouse(metadata)?;
        check_metadata_location(&canonical_s3_warehouse(root)?, &path)?;
        path
    };
    credentials.location_policy().check_read_path(&path)?;
    if crate::is_remote_uri(&path) {
        let store: std::sync::Arc<dyn crate::ObjectStore> = std::sync::Arc::new(
            crate::OpenDalObjectStore::with_credentials(credentials.clone()),
        );
        super::metadata::IcebergTableMetadata::load_from_store(&store, &path)
    } else {
        super::metadata::IcebergTableMetadata::load_from_file(&crate::local_path_from_location(
            &path,
        )?)
    }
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

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn map_cas_error_for_test(err: anyhow::Error) -> exn::Exn<IoError> {
    map_cas_error(err)
}
