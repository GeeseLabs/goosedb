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

//! Backing CAS object stores (OpenDAL remote and local filesystem) for `S3CasCatalog`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::fs::OpenOptions;
use std::fs::{self};
use std::io::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use aws_lc_rs::digest::SHA256;
use aws_lc_rs::digest::digest;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::Result as StoreResult;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::VersionedObject;
use goose_ir::ErrorCode;

use crate::IoError;
use crate::LocalPathPolicy;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::iceberg::s3_cas_catalog::io_to_store_err;
use crate::iceberg::s3_cas_catalog::is_s3_warehouse_uri;
use crate::object_store::before_deadline;
use crate::object_store::run_io_for_host;

/// Pure-computation placeholder store used only to derive canonical table locations without I/O.
pub(crate) struct NoopCasStore;

impl ObjectIO for NoopCasStore {
    fn validate_object_path(&self, _path: &str) -> StoreResult<()> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn get(&self, _path: &str) -> StoreResult<Vec<u8>> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn put(&self, _path: &str, _bytes: &[u8]) -> StoreResult<()> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }
}

impl CasObjectStore for NoopCasStore {
    fn exists(&self, _key: &str) -> Result<bool, S3CasError> {
        Err(S3CasError::from(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        )))
    }

    fn get_with_etag(&self, _path: &str) -> StoreResult<Option<VersionedObject>> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn put_if_not_exists(&self, _path: &str, _bytes: &[u8]) -> StoreResult<ConditionalWrite> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn put_if_match(
        &self,
        _path: &str,
        _expected_etag: &str,
        _bytes: &[u8],
    ) -> StoreResult<ConditionalWrite> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn delete(&self, _path: &str) -> StoreResult<()> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn delete_if_match(&self, _path: &str, _expected_etag: &str) -> StoreResult<ConditionalWrite> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }

    fn list_prefix(&self, _prefix: &str) -> StoreResult<Vec<String>> {
        Err(CatalogStoreError::invalid_input(
            "NoopCasStore does not perform object I/O",
        ))
    }
}

/// A string field of a JSON object.
pub(crate) fn json_str(bytes: &[u8], field: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    value.get(field)?.as_str().map(str::to_owned)
}

/// Striped counter recording every conditional pointer write sent to the backing store, so
/// post-error settlement can tell pre-write rejections apart from errors raised after the pointer
/// `PUT` was attempted.
#[derive(Clone)]
pub(crate) struct PointerWriteTracker(Arc<[AtomicU64; 64]>);

impl Default for PointerWriteTracker {
    fn default() -> Self {
        Self(Arc::new([const { AtomicU64::new(0) }; 64]))
    }
}

impl PointerWriteTracker {
    fn slot(key: &str) -> usize {
        (digest(&SHA256, key.as_bytes()).as_ref()[0] & 63) as usize
    }

    pub(crate) fn record(&self, key: &str) {
        if key.contains("/_catalog/tables/") {
            self.0[Self::slot(key)].fetch_add(1, Ordering::AcqRel);
        }
    }

    pub(crate) fn count(&self, key: &str) -> u64 {
        self.0[Self::slot(key)].load(Ordering::Acquire)
    }
}

pub(crate) struct OpenDalCasStore {
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    warehouse: String,
    store: OpenDalObjectStore,
    credentials: StorageCredentials,
    maintain_only: bool,
    pointer_writes: PointerWriteTracker,
}

impl OpenDalCasStore {
    pub(crate) fn new_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        warehouse: String,
        credentials: StorageCredentials,
        pointer_writes: PointerWriteTracker,
    ) -> Self {
        let store =
            OpenDalObjectStore::with_credentials_for_host(Arc::clone(&host), credentials.clone());
        Self {
            host,
            io,
            warehouse,
            store,
            credentials,
            maintain_only: false,
            pointer_writes,
        }
    }

    pub(crate) fn new_for_maintain_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        warehouse: String,
        credentials: StorageCredentials,
        pointer_writes: PointerWriteTracker,
    ) -> Self {
        let store = OpenDalObjectStore::with_credentials_for_maintain_for_host(
            Arc::clone(&host),
            credentials.clone(),
        );
        Self {
            host,
            io,
            warehouse,
            store,
            credentials,
            maintain_only: true,
            pointer_writes,
        }
    }

    fn run_cleanup_io<T: Send + 'static>(
        &self,
        fut: impl std::future::Future<Output = exn::Result<T, IoError>> + Send + 'static,
    ) -> exn::Result<T, IoError> {
        let deadline = goose_vector::QueryDeadline::after_ms_for_host(&self.host, Some(15_000));
        run_io_for_host(&self.host, &self.io, async move {
            before_deadline(deadline, fut).await
        })
    }

    fn check_write_policy(&self, path: &str) -> StoreResult<()> {
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(path).map_err(io_to_store_err)
        } else {
            policy.check_write_path(path).map_err(io_to_store_err)
        }
    }

    fn verify_cas_support(&self) -> StoreResult<()> {
        let store = self.store.clone();
        let warehouse = self.warehouse.clone();
        run_io_for_host(&self.host, &self.io, async move {
            store.verify_s3_conditional_write_support(&warehouse).await
        })
        .map_err(io_to_store_err)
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
    ) -> StoreResult<ConditionalWrite> {
        let failure = match outcome {
            Ok(Some(etag)) => return Ok(ConditionalWrite::Written { etag }),
            Ok(None) => None,
            Err(error) => Some(error),
        };
        let target = json_str(payload, "metadata_location");
        if target.is_none() && !path.ends_with(".metadata.json") {
            return failure.map_or(Ok(ConditionalWrite::PreconditionFailed), |error| {
                Err(io_to_store_err(error))
            });
        }
        match (self.landed(path, payload, target.as_deref()), failure) {
            (Ok(Some(etag)), _) => Ok(ConditionalWrite::Written { etag }),
            (Ok(None), None) => Ok(ConditionalWrite::PreconditionFailed),
            // The outcome stays unknown, so the caller keeps every file it may refer to.
            (_, Some(failure)) => Err(io_to_store_err(failure)),
            (Err(error), None) => Err(error),
        }
    }

    /// The ETag of `path` if it holds `payload`. A pointer that already moved on from `target`
    /// also proves the write, but has no ETag another commit could build on.
    fn landed(
        &self,
        path: &str,
        payload: &[u8],
        target: Option<&str>,
    ) -> StoreResult<Option<String>> {
        let store = self.store.clone();
        let key = path.to_owned();
        let current = self.run_cleanup_io(async move { store.read_with_etag(&key).await });
        let Some((etag, current)) = current.map_err(io_to_store_err)? else {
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
        let metadata = self.run_cleanup_io(async move { store.read_all(&head_key).await });
        let metadata: serde_json::Value =
            serde_json::from_slice(&metadata.map_err(io_to_store_err)?).map_err(|e| {
                CatalogStoreError::data_corruption(format!(
                    "Failed to parse Iceberg TableMetadata {}: {e}",
                    crate::redact_uri(&head)
                ))
            })?;
        let mut log = metadata["metadata-log"].as_array().into_iter().flatten();
        if log.any(|entry| entry["metadata-file"] == target) {
            return superseded();
        }
        Ok(None)
    }
}

impl ObjectIO for OpenDalCasStore {
    fn validate_object_path(&self, path: &str) -> StoreResult<()> {
        if !is_s3_warehouse_uri(path) {
            return Err(CatalogStoreError::invalid_input(format!(
                "invalid S3 object path: {}",
                crate::redact_uri(path)
            )));
        }
        self.credentials
            .location_policy()
            .check_read_path(path)
            .map_err(io_to_store_err)?;
        Ok(())
    }

    fn get(&self, path: &str) -> StoreResult<Vec<u8>> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let bytes = run_io_for_host(
            &self.host,
            &self.io,
            async move { store.read_all(&key).await },
        )
        .map_err(io_to_store_err)?;
        Ok(bytes.to_vec())
    }

    fn get_many(&self, paths: &[&str]) -> StoreResult<Vec<Vec<u8>>> {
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
        let width = crate::ObjectStoreScanOptions::default_for_host(&self.host)
            .io_concurrency
            .max(1);
        let mut fetched: Vec<Vec<u8>> = Vec::with_capacity(unique.len());
        for wave in unique.chunks(width) {
            let store = self.store.clone();
            let keys: Vec<String> = wave.to_vec();
            let batch = run_io_for_host(&self.host, &self.io, async move {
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
            .map_err(io_to_store_err)?;
            fetched.extend(batch.into_iter().map(|b| b.to_vec()));
        }
        if unique.len() == paths.len() {
            return Ok(fetched);
        }
        Ok(order.into_iter().map(|idx| fetched[idx].clone()).collect())
    }

    fn put(&self, path: &str, bytes: &[u8]) -> StoreResult<()> {
        self.validate_object_path(path)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(path).map_err(io_to_store_err)?;
        } else {
            policy.check_write_path(path).map_err(io_to_store_err)?;
        }
        self.verify_cas_support()?;
        let store = self.store.clone();
        let key = path.to_owned();
        let payload = bytes.to_vec();
        match run_io_for_host(&self.host, &self.io, async move {
            store.write_if_not_exists(&key, payload).await
        }) {
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::CasConflict => {
                let existing = self.get(path)?;
                if existing == bytes {
                    Ok(())
                } else {
                    Err(io_to_store_err(err))
                }
            }
            Err(err) => Err(io_to_store_err(err)),
        }
    }
}

impl CasObjectStore for OpenDalCasStore {
    fn exists(&self, key: &str) -> Result<bool, S3CasError> {
        self.validate_object_path(key).map_err(S3CasError::from)?;
        let store = self.store.clone();
        let key = key.to_owned();
        run_io_for_host(&self.host, &self.io, async move {
            store.object_exists(&key).await
        })
        .map_err(|err| S3CasError::from(io_to_store_err(err)))
    }

    fn get_with_etag(&self, path: &str) -> StoreResult<Option<VersionedObject>> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        let found = run_io_for_host(&self.host, &self.io, async move {
            store.read_with_etag(&key).await
        })
        .map_err(io_to_store_err)?;
        Ok(found.map(|(etag, bytes)| VersionedObject {
            etag,
            bytes: bytes.to_vec(),
        }))
    }

    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> StoreResult<ConditionalWrite> {
        self.validate_object_path(path)?;
        self.check_write_policy(path)?;
        self.verify_cas_support()?;
        self.pointer_writes.record(path);
        let store = self.store.clone();
        let key = path.to_owned();
        let payload = bytes.to_vec();
        let outcome = run_io_for_host(&self.host, &self.io, async move {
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
    ) -> StoreResult<ConditionalWrite> {
        self.validate_object_path(path)?;
        self.check_write_policy(path)?;
        self.verify_cas_support()?;
        self.pointer_writes.record(path);
        let store = self.store.clone();
        let key = path.to_owned();
        let etag = expected_etag.to_owned();
        let payload = bytes.to_vec();
        let outcome = run_io_for_host(&self.host, &self.io, async move {
            store
                .write_if_match_returning_etag(&key, &etag, payload)
                .await
        });
        self.settle(path, bytes, outcome)
    }

    fn delete(&self, path: &str) -> StoreResult<()> {
        self.validate_object_path(path)?;
        let store = self.store.clone();
        let key = path.to_owned();
        match run_io_for_host(&self.host, &self.io, async move {
            store.delete_object(&key).await
        }) {
            Ok(()) => Ok(()),
            Err(err) if err.code == ErrorCode::TableNotFound => Ok(()),
            Err(err) => Err(io_to_store_err(err)),
        }
    }

    fn delete_if_match(&self, path: &str, expected_etag: &str) -> StoreResult<ConditionalWrite> {
        if expected_etag.is_empty() {
            return Err(CatalogStoreError::invalid_input(
                "expected ETag cannot be empty",
            ));
        }
        self.validate_object_path(path)?;
        self.verify_cas_support()?;
        let store = self.store.clone();
        let key = path.to_owned();
        let etag = expected_etag.to_owned();
        let deleted = run_io_for_host(&self.host, &self.io, async move {
            store.delete_if_match(&key, &etag).await
        })
        .map_err(io_to_store_err)?;
        if deleted {
            Ok(ConditionalWrite::Written {
                etag: expected_etag.to_owned(),
            })
        } else {
            Ok(ConditionalWrite::PreconditionFailed)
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
        let width = crate::ObjectStoreScanOptions::default_for_host(&self.host)
            .io_concurrency
            .max(1);
        for wave in keys.chunks(width) {
            let store = self.store.clone();
            let batch = wave.to_vec();
            run_io_for_host(&self.host, &self.io, async move {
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
            .map_err(|err| S3CasError::from(io_to_store_err(err)))?;
        }
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<String>> {
        self.credentials
            .location_policy()
            .check_read_path(prefix)
            .map_err(io_to_store_err)?;
        // The listing names objects by their canonical URI, also below an `s3a://` prefix.
        let prefix = crate::canonicalize_remote_uri(prefix).map_err(io_to_store_err)?
            + if prefix.ends_with('/') { "/" } else { "" };
        let store = self.store.clone();
        let key = prefix.clone();
        let entries = match run_io_for_host(&self.host, &self.io, async move {
            store.list_entries(&key, true).await
        }) {
            Ok(entries) => entries,
            Err(err) if err.code == ErrorCode::TableNotFound => return Ok(Vec::new()),
            Err(err) => return Err(io_to_store_err(err)),
        };
        let mut paths: Vec<String> = entries
            .into_iter()
            .filter(|e| !e.is_dir && e.uri.starts_with(&prefix))
            .map(|e| e.uri)
            .collect();
        paths.sort();
        Ok(paths)
    }
}

/// Local catalog objects use immutable byte snapshots and serialized pointer updates.
pub struct LocalFsCasStore {
    host: Arc<goose_ir::GlobalContext>,
    lh: Arc<crate::LakehouseGlobalContext>,
    root: PathBuf,
    catalog_uri: String,
    credentials: StorageCredentials,
    maintain_only: bool,
    pointer_writes: PointerWriteTracker,
}

fn etag(bytes: &[u8]) -> String {
    digest(&SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            write!(s, "{b:02x}").expect("writing to a string");
            s
        })
}

/// Retries transient Windows file-sharing/access denials (`ERROR_ACCESS_DENIED` = 5,
/// `ERROR_SHARING_VIOLATION` = 32) that occur when another process, concurrent reader, or file
/// scanner briefly holds a handle during atomic `MoveFileExW` replacement, deletion, or reads.
#[cfg(any(windows, feature = "test-utils"))]
pub fn is_transient_windows_fs_error(err: &std::io::Error) -> bool {
    err.kind() == ErrorKind::PermissionDenied || matches!(err.raw_os_error(), Some(5 | 32))
}

#[cfg(any(windows, feature = "test-utils"))]
pub const WINDOWS_FS_RETRY_DELAYS_MS: &[u64] = &[
    1, 2, 4, 8, 12, 16, 20, 25, 25, 25, 25, 25, 25, 50, 50, 50, 50, 50, 50, 50,
];

#[cfg(any(windows, feature = "test-utils"))]
pub fn retry_windows_transient_op<T, E, State>(
    mut state: State,
    mut op: impl FnMut(State) -> Result<T, (State, E)>,
    is_transient: impl Fn(&E) -> bool,
    mut sleep: impl FnMut(std::time::Duration),
) -> Result<T, E> {
    for &delay_ms in WINDOWS_FS_RETRY_DELAYS_MS {
        match op(state) {
            Ok(val) => return Ok(val),
            Err((next, err)) if is_transient(&err) => {
                state = next;
                sleep(std::time::Duration::from_millis(delay_ms));
            }
            Err((_, err)) => return Err(err),
        }
    }
    op(state).map_err(|(_, err)| err)
}

#[cfg(windows)]
fn windows_retry_sleep(delay: std::time::Duration) {
    std::thread::sleep(delay);
}

fn persist_temp_file(
    tmp: tempfile::NamedTempFile,
    path: &Path,
    replace: bool,
) -> std::io::Result<()> {
    #[cfg(not(windows))]
    {
        if replace {
            tmp.persist(path).map(|_| ()).map_err(|e| e.error)
        } else {
            tmp.persist_noclobber(path).map(|_| ()).map_err(|e| e.error)
        }
    }
    #[cfg(windows)]
    {
        retry_windows_transient_op(
            tmp,
            |current| {
                let res = if replace {
                    current.persist(path)
                } else {
                    current.persist_noclobber(path)
                };
                match res {
                    Ok(_) => Ok(()),
                    Err(e) => Err((e.file, e.error)),
                }
            },
            is_transient_windows_fs_error,
            windows_retry_sleep,
        )
    }
}

fn read_bytes_resilient(path: &Path) -> std::io::Result<Vec<u8>> {
    #[cfg(not(windows))]
    {
        fs::read(path)
    }
    #[cfg(windows)]
    {
        retry_windows_transient_op(
            (),
            |()| fs::read(path).map_err(|e| ((), e)),
            is_transient_windows_fs_error,
            windows_retry_sleep,
        )
    }
}

fn remove_file_resilient(path: &Path) -> std::io::Result<()> {
    #[cfg(not(windows))]
    {
        fs::remove_file(path)
    }
    #[cfg(windows)]
    {
        retry_windows_transient_op(
            (),
            |()| fs::remove_file(path).map_err(|e| ((), e)),
            is_transient_windows_fs_error,
            windows_retry_sleep,
        )
    }
}

fn metadata_resilient(path: &Path) -> std::io::Result<fs::Metadata> {
    #[cfg(not(windows))]
    {
        fs::metadata(path)
    }
    #[cfg(windows)]
    {
        retry_windows_transient_op(
            (),
            |()| fs::metadata(path).map_err(|e| ((), e)),
            is_transient_windows_fs_error,
            windows_retry_sleep,
        )
    }
}

fn read(path: &Path) -> StoreResult<Option<VersionedObject>> {
    match read_bytes_resilient(path) {
        Ok(bytes) => Ok(Some(VersionedObject {
            etag: etag(&bytes),
            bytes,
        })),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

// Windows canonicalization adds a verbatim drive prefix to ordinary file URI
// paths. Require the same drive and all the same components after that prefix.
fn same_catalog_path(path: &Path, resolved: &Path) -> bool {
    #[cfg(windows)]
    {
        use std::path::Component::Prefix;
        use std::path::Prefix::Disk;
        use std::path::Prefix::VerbatimDisk;

        let mut input = path.components();
        let mut actual = resolved.components();
        if let (Some(Prefix(a)), Some(Prefix(b))) = (input.next(), actual.next())
            && let (Disk(left), VerbatimDisk(right)) = (a.kind(), b.kind())
        {
            return left == right && input.eq(actual);
        }
    }
    path == resolved
}

fn local_cas_shard(path: &Path) -> usize {
    digest(&SHA256, path.as_os_str().as_encoded_bytes()).as_ref()[0] as usize
}

/// Acquires an exclusive advisory lock on `lock_path`, retrying on Unix if the locked inode was
/// unlinked or replaced while waiting so cross-process `flock` mutual exclusion holds across
/// lock-file cleanup.
fn acquire_local_cas_lock(lock_path: &Path) -> StoreResult<File> {
    loop {
        if lock_path.is_symlink() {
            return Err(CatalogStoreError::access_denied("invalid catalog lock"));
        }
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock.lock()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let fd_meta = lock.metadata()?;
            match fs::symlink_metadata(lock_path) {
                Ok(path_meta)
                    if !path_meta.file_type().is_symlink()
                        && path_meta.dev() == fd_meta.dev()
                        && path_meta.ino() == fd_meta.ino() =>
                {
                    return Ok(lock);
                }
                Ok(path_meta) if path_meta.file_type().is_symlink() => {
                    return Err(CatalogStoreError::access_denied("invalid catalog lock"));
                }
                Ok(_) => continue,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            }
        }
        #[cfg(not(unix))]
        {
            return Ok(lock);
        }
    }
}

/// Safely removes `lock_path` only while holding a non-blocking exclusive lock on that exact
/// inode and confirming `data_path` no longer exists.
fn try_cleanup_local_lock_file(data_path: &Path, lock_path: &Path) {
    if data_path.exists() || lock_path.is_symlink() {
        return;
    }
    let Ok(lock) = File::options().read(true).write(true).open(lock_path) else {
        return;
    };
    if lock.try_lock().is_err() {
        return;
    }
    if data_path.exists() {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let Ok(fd_meta) = lock.metadata() else {
            return;
        };
        let Ok(path_meta) = fs::symlink_metadata(lock_path) else {
            return;
        };
        if path_meta.file_type().is_symlink()
            || path_meta.dev() != fd_meta.dev()
            || path_meta.ino() != fd_meta.ino()
        {
            return;
        }
        let _ = remove_file_resilient(lock_path);
    }
    #[cfg(not(unix))]
    {
        drop(lock);
        if !data_path.exists() && !lock_path.is_symlink() {
            let _ = remove_file_resilient(lock_path);
        }
    }
}

/// Removes the advisory `.{name}.lock` sidecar for a dropped local CAS pointer file once the
/// pointer itself has been deleted and no table data remains to be rediscovered.
pub(crate) fn cleanup_local_pointer_lock(lh: &crate::LakehouseGlobalContext, path: &Path) {
    let Some(parent) = path.parent() else {
        return;
    };
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let _guard = lh.services.cas_shards[local_cas_shard(path)].lock();
    let lock_path = parent.join(format!(".{name}.lock"));
    try_cleanup_local_lock_file(path, &lock_path);
}

/// Runs `f` while holding the per-pointer shard mutex and flock for `pointer_path`, passing the
/// pointer file's current SHA-256 etag (`None` when the pointer file does not exist). Cleans up
/// the lock file afterward if the pointer file does not exist.
pub(crate) fn with_local_pointer_lock<T>(
    lh: &crate::LakehouseGlobalContext,
    pointer_path: &Path,
    f: impl FnOnce(Option<&str>) -> exn::Result<T, IoError>,
) -> exn::Result<T, IoError> {
    let Some(parent) = pointer_path.parent() else {
        return f(None);
    };
    let Some(name) = pointer_path.file_name().and_then(|n| n.to_str()) else {
        return f(None);
    };
    let _guard = lh.services.cas_shards[local_cas_shard(pointer_path)].lock();
    if !parent.exists() {
        return f(None);
    }
    let lock_path = parent.join(format!(".{name}.lock"));
    let lock = acquire_local_cas_lock(&lock_path)
        .map_err(|e| IoError::access_denied(format!("Failed to lock catalog pointer: {e}")))?;
    let current_etag = read(pointer_path)
        .map_err(|e| IoError::internal(format!("Failed to read catalog pointer: {e}")))?
        .map(|obj| obj.etag);
    let result = f(current_etag.as_deref());
    drop(lock);
    if !pointer_path.exists() {
        try_cleanup_local_lock_file(pointer_path, &lock_path);
    }
    result
}

impl LocalFsCasStore {
    pub fn new(root: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
        Self::new_for_host(host, io, root, credentials)
    }

    pub fn new_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::new_with_tracker_for_host(host, io, root, credentials, PointerWriteTracker::default())
    }

    pub(crate) fn new_with_tracker_for_host(
        host: Arc<goose_ir::GlobalContext>,
        _io: Arc<crate::IoGlobalContext>,
        root: &str,
        credentials: StorageCredentials,
        pointer_writes: PointerWriteTracker,
    ) -> exn::Result<Self, IoError> {
        let root = LocalPathPolicy::resolve_path(&crate::local_path_from_location(root)?)?;
        let catalog_uri = format!(
            "{}/_catalog/",
            crate::iceberg::metadata::path_to_file_uri_for_host(&host, &root)?
                .trim_end_matches('/')
        );
        let lh = crate::LakehouseGlobalContext::of(&host);
        Ok(Self {
            host,
            lh,
            root,
            credentials,
            catalog_uri,
            maintain_only: false,
            pointer_writes,
        })
    }

    pub(crate) fn new_for_maintain_with_tracker_for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root: &str,
        credentials: StorageCredentials,
        pointer_writes: PointerWriteTracker,
    ) -> exn::Result<Self, IoError> {
        let mut store =
            Self::new_with_tracker_for_host(host, io, root, credentials, pointer_writes)?;
        store.maintain_only = true;
        Ok(store)
    }

    fn path(&self, key: &str) -> StoreResult<PathBuf> {
        self.credentials
            .location_policy()
            .check_read_path(key)
            .map_err(io_to_store_err)?;
        // Catalog segments are already encoded by the catalog. Keep a literal
        // percent escape distinct from a path separator or a parent component.
        let path = if let Some(tail) = key.strip_prefix(&self.catalog_uri) {
            if !(tail.split('/').all(|part| !matches!(part, "." | "..")) && !tail.starts_with('/'))
            {
                return Err(CatalogStoreError::invalid_input("invalid catalog path"));
            }
            self.root.join("_catalog").join(tail)
        } else {
            crate::local_path_from_location(key).map_err(io_to_store_err)?
        };
        if path.is_symlink() {
            return Err(CatalogStoreError::access_denied("invalid catalog symlink"));
        }
        let resolved = LocalPathPolicy::resolve_path(&path).map_err(io_to_store_err)?;
        if !(resolved.starts_with(&self.root) && same_catalog_path(&path, &resolved)) {
            return Err(CatalogStoreError::access_denied(
                "catalog path outside warehouse or through symbolic link",
            ));
        }
        Ok(resolved)
    }

    fn change(
        &self,
        key: &str,
        expected: Option<&str>,
        bytes: Option<&[u8]>,
    ) -> StoreResult<ConditionalWrite> {
        let path = self.path(key)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(key).map_err(io_to_store_err)?;
        } else {
            policy.check_write_path(key).map_err(io_to_store_err)?;
        }
        let parent = path
            .parent()
            .ok_or_else(|| CatalogStoreError::invalid_input("missing parent"))?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| CatalogStoreError::invalid_input("invalid filename"))?;
        let _guard = self.lh.services.cas_shards[local_cas_shard(&path)].lock();
        fs::create_dir_all(parent)?;
        let lock_path = parent.join(format!(".{name}.lock"));
        let lock = acquire_local_cas_lock(&lock_path)?;
        // Never unlink the lock while a live CAS pointer may have concurrent waiters.
        let current = read(&path)?;
        if (expected.is_some() || bytes.is_some())
            && current.as_ref().map(|o| o.etag.as_str()) != expected
        {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        let tag = if let Some(bytes) = bytes {
            self.pointer_writes.record(key);
            let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
            tmp.write_all(bytes)?;
            tmp.as_file().sync_all()?;
            if expected.is_some() {
                persist_temp_file(tmp, &path, true)
                    .map_err(CatalogStoreError::from)
                    .map_err(|e| {
                        e.with_context_msg(format!(
                            "failed to persist temporary file to {}",
                            path.display()
                        ))
                    })?;
            } else if let Err(e) = persist_temp_file(tmp, &path, false) {
                if e.kind() == ErrorKind::AlreadyExists {
                    return Ok(ConditionalWrite::PreconditionFailed);
                }
                return Err(CatalogStoreError::from(e).with_context_msg(format!(
                    "failed to persist temporary file to {}",
                    path.display()
                )));
            }
            etag(bytes)
        } else if let Some(obj) = current {
            self.ensure_tombstone_before_unlink(key, &path, &obj.bytes)?;
            remove_file_resilient(&path)?;
            crate::local_io::sync_parent_dir(&path)?;
            drop(lock);
            try_cleanup_local_lock_file(&path, &lock_path);
            return Ok(ConditionalWrite::Written { etag: obj.etag });
        } else {
            return Ok(ConditionalWrite::PreconditionFailed);
        };
        crate::local_io::sync_parent_dir(&path)?;
        Ok(ConditionalWrite::Written { etag: tag })
    }

    /// Writes an immutable write-once object (unique UUID data/manifest/metadata file) using
    /// atomic exclusive link (`persist_noclobber`) without emitting a persistent `.{name}.lock`
    /// sidecar file on disk.
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        let path = self.path(key)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(key).map_err(io_to_store_err)?;
        } else {
            policy.check_write_path(key).map_err(io_to_store_err)?;
        }
        let parent = path
            .parent()
            .ok_or_else(|| CatalogStoreError::invalid_input("missing parent"))?;
        let _guard = self.lh.services.cas_shards[local_cas_shard(&path)].lock();
        fs::create_dir_all(parent)?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(bytes)?;
        tmp.as_file().sync_all()?;
        match persist_temp_file(tmp, &path, false) {
            Ok(()) => {
                crate::local_io::sync_parent_dir(&path)?;
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                if read_bytes_resilient(&path)? != bytes {
                    return Err(CatalogStoreError::conflict(
                        "immutable catalog object exists",
                    ));
                }
                Ok(())
            }
            Err(e) => Err(CatalogStoreError::from(e).with_context_msg(format!(
                "failed to persist temporary file to {}",
                path.display()
            ))),
        }
    }

    /// Creates and fsyncs `.{table}.tombstone` inside the active pointer lock before unlinking
    /// a local table pointer whose files still exist on disk, closing any crash or delayed-unbury
    /// window where legacy discovery could resurrect the dropped or renamed table.
    fn ensure_tombstone_before_unlink(
        &self,
        key: &str,
        path: &Path,
        pointer_bytes: &[u8],
    ) -> StoreResult<()> {
        let Some(tail) = key.strip_prefix(&self.catalog_uri) else {
            return Ok(());
        };
        let Some(table_rel) = tail.strip_prefix("tables/") else {
            return Ok(());
        };
        let Some(rel_stem) = table_rel.strip_suffix(".json") else {
            return Ok(());
        };
        let Some((parent, name)) = path.parent().zip(path.file_name().and_then(|n| n.to_str()))
        else {
            return Ok(());
        };
        let Some(table) = name.strip_suffix(".json") else {
            return Ok(());
        };
        let table_dir = self.root.join(rel_stem);
        let data_dir = json_str(pointer_bytes, "metadata_location")
            .and_then(|loc| crate::local_path_from_location(&loc).ok())
            .and_then(|p| Some(p.parent()?.parent()?.to_path_buf()))
            .or_else(|| {
                json_str(pointer_bytes, "location")
                    .and_then(|loc| crate::local_path_from_location(&loc).ok())
            });
        if !table_dir.exists() && !data_dir.is_some_and(|dir| dir.exists()) {
            return Ok(());
        }
        let tombstone = parent.join(format!(".{table}.tombstone"));
        let tombstone_uri =
            crate::iceberg::metadata::path_to_file_uri_for_host(&self.host, &tombstone)
                .map_err(io_to_store_err)?;
        self.credentials
            .location_policy()
            .check_write_path(&tombstone_uri)
            .map_err(io_to_store_err)?;
        if tombstone.is_symlink() {
            return Err(io_to_store_err(
                IoError::access_denied("Invalid catalog tombstone").into(),
            ));
        }
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tombstone)
        {
            Ok(_) => {
                crate::local_io::sync_parent_dir(&tombstone).map_err(|e| {
                    io_to_store_err(crate::local_access_error(&tombstone, e).into())
                })?;
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                if tombstone.is_symlink() {
                    return Err(io_to_store_err(
                        IoError::access_denied("Invalid catalog tombstone").into(),
                    ));
                }
            }
            Err(e) => {
                return Err(io_to_store_err(
                    crate::local_access_error(&tombstone, e).into(),
                ));
            }
        }
        Ok(())
    }

    /// Unconditionally deletes an object without creating a new `.{name}.lock` sidecar, and
    /// safely sweeps any pre-existing `.{name}.lock` left by older versions under `flock`.
    fn delete_unconditional(&self, key: &str) -> StoreResult<()> {
        let path = self.path(key)?;
        let policy = self.credentials.location_policy();
        if self.maintain_only {
            policy.check_maintain_path(key).map_err(io_to_store_err)?;
        } else {
            policy.check_write_path(key).map_err(io_to_store_err)?;
        }
        let _guard = self.lh.services.cas_shards[local_cas_shard(&path)].lock();
        let is_table_pointer = key
            .strip_prefix(&self.catalog_uri)
            .and_then(|tail| tail.strip_prefix("tables/"))
            .is_some_and(|rel| rel.ends_with(".json"));
        let existing_lock_path = path
            .parent()
            .zip(path.file_name().and_then(|n| n.to_str()))
            .map(|(parent, name)| parent.join(format!(".{name}.lock")));
        let existing_lock = match existing_lock_path.as_deref() {
            Some(lock_path) if is_table_pointer || lock_path.exists() || lock_path.is_symlink() => {
                Some(acquire_local_cas_lock(lock_path)?)
            }
            _ => None,
        };
        if is_table_pointer && let Some(obj) = read(&path)? {
            self.ensure_tombstone_before_unlink(key, &path, &obj.bytes)?;
        }
        match remove_file_resilient(&path) {
            Ok(()) => {
                let _ = crate::local_io::sync_parent_dir(&path);
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        drop(existing_lock);
        if let Some(lock_path) = existing_lock_path {
            try_cleanup_local_lock_file(&path, &lock_path);
        }
        Ok(())
    }
}

impl ObjectIO for LocalFsCasStore {
    fn validate_object_path(&self, key: &str) -> StoreResult<()> {
        self.path(key).map(|_| ())
    }

    fn get(&self, key: &str) -> StoreResult<Vec<u8>> {
        let path = self.path(key)?;
        read_bytes_resilient(&path)
            .map_err(CatalogStoreError::from)
            .map_err(|e| e.with_context_msg(format!("Failed to read {}", path.display())))
    }

    fn get_many(&self, paths: &[&str]) -> StoreResult<Vec<Vec<u8>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        if paths.len() == 1 {
            return Ok(vec![self.get(paths[0])?]);
        }
        let mut unique: Vec<Vec<u8>> = Vec::new();
        let mut index_by_path: HashMap<&str, usize> = HashMap::with_capacity(paths.len());
        let mut order: Vec<usize> = Vec::with_capacity(paths.len());
        for &path in paths {
            if let Some(&idx) = index_by_path.get(path) {
                order.push(idx);
            } else {
                let bytes = self.get(path)?;
                let idx = unique.len();
                unique.push(bytes);
                index_by_path.insert(path, idx);
                order.push(idx);
            }
        }
        if unique.len() == paths.len() {
            return Ok(unique);
        }
        Ok(order.into_iter().map(|idx| unique[idx].clone()).collect())
    }

    fn put(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        self.put_immutable(key, bytes)
    }
}

impl CasObjectStore for LocalFsCasStore {
    fn exists(&self, key: &str) -> Result<bool, S3CasError> {
        let path = self.path(key).map_err(S3CasError::from)?;
        match metadata_resilient(&path) {
            Ok(meta) => Ok(meta.is_file()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(S3CasError::from(io_to_store_err(
                crate::local_access_error(&path, e).into(),
            ))),
        }
    }

    fn get_with_etag(&self, key: &str) -> StoreResult<Option<VersionedObject>> {
        read(&self.path(key)?)
    }

    fn put_if_not_exists(&self, key: &str, bytes: &[u8]) -> StoreResult<ConditionalWrite> {
        self.change(key, None, Some(bytes))
    }

    fn put_if_match(&self, key: &str, tag: &str, bytes: &[u8]) -> StoreResult<ConditionalWrite> {
        self.change(key, Some(tag), Some(bytes))
    }

    fn delete_if_match(&self, key: &str, tag: &str) -> StoreResult<ConditionalWrite> {
        self.change(key, Some(tag), None)
    }

    fn delete(&self, key: &str) -> StoreResult<()> {
        self.delete_unconditional(key)
    }

    fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<String>> {
        let path = self.path(prefix)?;
        let mut pending = vec![if prefix.ends_with('/') || path.is_dir() {
            path
        } else {
            path.parent()
                .ok_or_else(|| CatalogStoreError::invalid_input("missing parent"))?
                .to_owned()
        }];
        let mut out = Vec::new();
        while let Some(dir) = pending.pop() {
            if !dir.starts_with(&self.root) {
                return Err(CatalogStoreError::access_denied("invalid catalog prefix"));
            }
            let entries = match fs::read_dir(dir) {
                Ok(e) => e,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                let entry = entry?;
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    pending.push(entry.path())
                } else if kind.is_file() {
                    let key = if prefix.starts_with(&self.catalog_uri) {
                        let child = entry.path();
                        let suffix = child
                            .strip_prefix(self.root.join("_catalog"))?
                            .to_str()
                            .ok_or_else(|| {
                                CatalogStoreError::invalid_input("invalid catalog key")
                            })?;
                        // Catalog keys always use URI separators and keep encoded segments literal.
                        #[cfg(windows)]
                        let suffix = suffix.replace('\\', "/");
                        format!("{}{suffix}", self.catalog_uri)
                    } else if prefix.starts_with("file://") {
                        crate::iceberg::metadata::path_to_file_uri(&entry.path())
                            .map_err(io_to_store_err)?
                    } else {
                        entry.path().to_string_lossy().into_owned()
                    };
                    if key.starts_with(prefix) {
                        out.push(key)
                    }
                }
            }
        }
        out.sort();
        Ok(out)
    }
}
